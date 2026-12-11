package spdk

import (
	"crypto/tls"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/google/uuid"
	"github.com/sirupsen/logrus"

	"github.com/longhorn/types/pkg/generated/spdkrpc"

	spdkclient "github.com/longhorn/go-spdk-helper/pkg/spdk/client"
	spdktypes "github.com/longhorn/go-spdk-helper/pkg/spdk/types"

	"github.com/longhorn/longhorn-spdk-engine/pkg/client"
	"github.com/longhorn/longhorn-spdk-engine/pkg/types"
	"github.com/longhorn/longhorn-spdk-engine/pkg/util"
)

const (
	DiskTypeFilesystem = "filesystem"
	DiskTypeBlock      = "block"

	ReplicaRebuildingLvolSuffix  = "rebuilding"
	ReplicaExpiredLvolSuffix     = "expired"
	ReplicaCloningLvolSuffix     = "cloning"
	RebuildingSnapshotNamePrefix = "rebuild"

	SyncTimeout = 60 * time.Minute

	maxRetries    = 30
	retryInterval = 1 * time.Second

	disconnectMaxRetries    = 5
	disconnectRetryInterval = 1 * time.Second

	MaxShallowCopyWaitTime   = 72 * time.Hour
	ShallowCopyCheckInterval = 3 * time.Second

	MaxSnapshotCloneWaitTime         = 72 * time.Hour
	SnapshotCloneStatusCheckInterval = 3 * time.Second
)

const (
	// Timeouts for RAID base bdev (replica), production-tuned: a dead replica
	// path must be declared lost within seconds — volume failover and
	// instance-manager kick recovery are choreographed around a 3s controller
	// loss. Ordering constraint (bdev_nvme attach validation):
	// reconnect_delay_sec <= fast_io_fail_timeout_sec <= ctrlr_loss_timeout_sec.
	replicaCtrlrLossTimeoutSec  = 3
	replicaReconnectDelaySec    = 2
	replicaFastIOFailTimeoutSec = 2
	// RDMA retransmit exponent (4.096us * 2^13 ≈ 33ms per retry), tuned
	// alongside the loss tuple.
	replicaTransportAckTimeout = 13
	replicaKeepAliveTimeoutMs  = 10000
	replicaMultipath           = "disable"

	// Rebuild-path bdev_nvme timeouts, applied to the clone/rebuild remote
	// attaches in replica.go. Generous enough to ride out a slow-but-alive
	// rebuild source without declaring it dead (the source is often the
	// volume's only healthy replica, so a premature controller loss cascades
	// into a faulted volume). Must respect SPDK's attach-time ordering
	// reconnect_delay_sec <= fast_io_fail_timeout_sec <= ctrlr_loss_timeout_sec
	// (rpc_bdev_nvme_attach_controller validation in bdev_nvme.c).
	rebuildCtrlrLossTimeoutSec  = 30
	rebuildReconnectDelaySec    = 5
	rebuildFastIOFailTimeoutSec = 15

	// RDMA priority class 0-7 maps to IPv4 TOS / IPv6 traffic class as
	// TOS = priority << 5 (Class Selector DSCP). 0 is the rdma-core / SPDK
	// default (untagged / CS0). Override with LONGHORN_V2_RDMA_PRIORITY_CLASS.
	defaultRdmaPriorityClass = 0
	rdmaPriorityClassMax     = 7

	// SPDK's built-in iobuf pool baselines (v26.05 defaults) and buffer sizes.
	// The pools live in hugepage memory; every data-moving subsystem (bdev,
	// accel, and — since v26.05 — the nvmf transports) draws per-I/O buffers
	// from them.
	iobufBaseSmallPoolCount uint64 = 8192
	iobufBaseLargePoolCount uint64 = 4096
	iobufSmallBufsize       uint64 = 8192
	iobufLargeBufsize       uint64 = 135168

	// The iobuf pools' share of the SPDK hugepage allocation is decided in
	// iobufPoolCounts (default 50%, LONGHORN_V2_IOBUF_BUDGET_PERCENT).

	// accelMlx5MkeysPerCore is the per-core scaling factor for accel_mlx5's mkey
	// pool. SPDK enforces a minimum of ACCEL_MLX5_MAX_MKEYS_IN_TASK(16) per core;
	// the upstream 2047 total can ENOMEM on ConnectX firmware that advertises
	// crc32c but can't back that many PSVs. 64/core scales with the pinned cores.
	accelMlx5MkeysPerCore uint32 = 64
)

// accelMlx5NumRequests sizes the per-device mkey pool for the accel_mlx5 scan.
// SPDK enforces num_requests/cores >= ACCEL_MLX5_MAX_MKEYS_IN_TASK(16), where
// "cores" is spdk_env_get_core_count() (the SPDK cpumask's bit count). The IM
// wrapper exports LONGHORN_V2_SPDK_CPUMASK; we count its bits.
func accelMlx5NumRequests() uint32 {
	return uint32(spdkCoreCount()) * accelMlx5MkeysPerCore
}

// spdkCoreCount counts bits in LONGHORN_V2_SPDK_CPUMASK (set by the IM wrapper
// from --spdk-cpumask), matching spdk_env_get_core_count() inside spdk_tgt. Hex,
// optionally 0x-prefixed. Falls back to runtime.NumCPU() when unset.
func spdkCoreCount() int {
	mask := strings.TrimSpace(os.Getenv("LONGHORN_V2_SPDK_CPUMASK"))
	if mask == "" {
		c := runtime.NumCPU()
		if c < 1 {
			c = 1
		}
		return c
	}
	mask = strings.TrimPrefix(strings.TrimPrefix(mask, "0x"), "0X")
	v, err := strconv.ParseUint(mask, 16, 64)
	if err != nil || v == 0 {
		c := runtime.NumCPU()
		if c < 1 {
			c = 1
		}
		return c
	}
	count := 0
	for ; v != 0; v >>= 1 {
		if v&1 == 1 {
			count++
		}
	}
	return count
}

// shallowCopyPipelineDepth reads LONGHORN_V2_SHALLOW_COPY_PIPELINE_DEPTH, the
// QD passed to bdev_lvol_start_(range_)shallow_copy during replica rebuild.
// Depth 1 (the default) keeps the SPDK strict-serial walker — one cluster
// read+write in flight at a time; the helper omits it from the wire request,
// so the default is compatible with SPDK targets lacking the pipelining
// patch. Higher depths let the walker keep multiple cluster_sz DMA buffers in
// flight on the source side, removing the QD=1 ceiling on rebuild throughput,
// and require the shallow-copy pipelining patch on the SPDK side. Peak
// source-side memory is depth*cluster_sz per active rebuild. Values below 1
// are clamped to 1.
func shallowCopyPipelineDepth() uint32 {
	v := envIntOrDefault("LONGHORN_V2_SHALLOW_COPY_PIPELINE_DEPTH", 1)
	if v < 1 {
		return 1
	}
	return uint32(v)
}

// defaultShallowCopyPipelineDepth is resolved once at process start; see
// shallowCopyPipelineDepth for semantics.
var defaultShallowCopyPipelineDepth = shallowCopyPipelineDepth()

const envLvstoreMdPagesPerClusterRatio = "LONGHORN_V2_LVSTORE_MD_PAGES_PER_CLUSTER_RATIO"

const (
	envLvstoreClusterSize = "LONGHORN_V2_LVSTORE_CLUSTER_SIZE"
	// Default: 32 MiB clusters (fewer md pages and cluster allocations per
	// GiB on large volumes).
	fallbackLvstoreClusterSize uint64 = 32 * 1024 * 1024
	minLvstoreClusterSize      uint64 = 1024 * 1024
	maxLvstoreClusterSize      uint64 = 1024 * 1024 * 1024
)

// lvstoreClusterSize reads LONGHORN_V2_LVSTORE_CLUSTER_SIZE (bytes), the
// blobstore cluster size for new lvstores. It must be a power of 2 between
// 1 MiB and 1 GiB. Unset, empty or invalid values fall back to 32 MiB.
func lvstoreClusterSize() uint64 {
	raw, ok := os.LookupEnv(envLvstoreClusterSize)
	if !ok || strings.TrimSpace(raw) == "" {
		return fallbackLvstoreClusterSize
	}
	v, err := strconv.ParseUint(strings.TrimSpace(raw), 10, 64)
	if err != nil || v < minLvstoreClusterSize || v > maxLvstoreClusterSize || v&(v-1) != 0 {
		logrus.Warnf("Ignoring invalid %v=%q (want a power of 2 from %d to %d bytes), using %d",
			envLvstoreClusterSize, raw, minLvstoreClusterSize, maxLvstoreClusterSize, fallbackLvstoreClusterSize)
		return fallbackLvstoreClusterSize
	}
	return v
}

// defaultClusterSize is the cluster size of every lvstore that this instance
// manager creates or serves. It is resolved once at process start. Besides
// lvstore creation, all ActualSize and rebuild-progress math multiplies SPDK
// cluster counts by it, so addBlockDevice refuses a lvstore with a different
// cluster size.
var defaultClusterSize = lvstoreClusterSize()

const envRdmaPriorityClass = "LONGHORN_V2_RDMA_PRIORITY_CLASS"

// rdmaPriorityClass reads LONGHORN_V2_RDMA_PRIORITY_CLASS (IEEE 802.1p / RoCE
// priority 0-7). Out-of-range or unparseable values fall back to 0, the
// rdma-core / SPDK default.
func rdmaPriorityClass() int {
	v := envIntOrDefault(envRdmaPriorityClass, defaultRdmaPriorityClass)
	if v < 0 || v > rdmaPriorityClassMax {
		return defaultRdmaPriorityClass
	}
	return v
}

// replicaTransportTos is the IPv4 TOS / IPv6 traffic-class byte SPDK passes
// to rdma_set_option(RDMA_OPTION_ID_TOS). Mapping is the NVIDIA / rdma-core
// default: TOS = priority << 5, which places the 3-bit priority in the
// Class Selector DSCP bits (priority 0 → TOS 0 / DSCP 0; priority 3 → TOS
// 96 / DSCP 24). 0 omits the field on the wire (omitempty) so SPDK keeps
// its built-in default.
func replicaTransportTos() int {
	return rdmaPriorityClass() << 5
}

func lvstoreMdPagesPerClusterRatio() uint32 {
	v := envIntOrDefault(envLvstoreMdPagesPerClusterRatio, defaultLvstoreMdPagesPerClusterRatio)
	if v < 100 {
		return defaultLvstoreMdPagesPerClusterRatio
	}
	return uint32(v)
}

func resolveLvstoreMdPagesPerClusterRatio(ratio uint32) uint32 {
	if ratio >= 100 {
		return ratio
	}
	return lvstoreMdPagesPerClusterRatio()
}

var (
	// ErrEngineFrontendCreateInvalidArgument indicates the create request carries
	// invalid input, such as an unparsable target address.
	ErrEngineFrontendCreateInvalidArgument = errors.New("engine frontend create invalid argument")
	// ErrEngineFrontendCreatePrecondition indicates the frontend is not in a
	// state that can satisfy create preconditions.
	ErrEngineFrontendCreatePrecondition = errors.New("engine frontend create precondition failed")
	// ErrEngineFrontendLifecyclePrecondition indicates suspend/resume/delete
	// cannot proceed because the frontend is in an incompatible state.
	ErrEngineFrontendLifecyclePrecondition = errors.New("engine frontend lifecycle precondition failed")
	// ErrEngineFrontendLifecycleUnimplemented indicates the requested lifecycle
	// operation is not implemented for the current frontend type.
	ErrEngineFrontendLifecycleUnimplemented = errors.New("engine frontend lifecycle unimplemented")
)

var (
	// ErrRecoverDeviceNotFound indicates the NVMe device was not found on the
	// host during recovery. The persisted record should be removed.
	ErrRecoverDeviceNotFound = errors.New("device not found on host during recovery")
	// ErrRecoveryCancelled indicates that recovery was aborted because a
	// concurrent operation (e.g. EngineFrontendCreate) changed the ef state
	// from Pending, meaning host-level operations should not proceed.
	ErrRecoveryCancelled = errors.New("recovery cancelled by concurrent operation")
)

var (
	// ErrSwitchOverTargetInvalidInput indicates invalid user input for a target switchover request.
	ErrSwitchOverTargetInvalidInput = errors.New("invalid switchover target request")
	// ErrSwitchOverTargetPrecondition indicates the current frontend state cannot satisfy switchover preconditions.
	ErrSwitchOverTargetPrecondition = errors.New("switchover target precondition failed")
	// ErrSwitchOverTargetEngineNotFound indicates no engine can be resolved from the target side.
	ErrSwitchOverTargetEngineNotFound = errors.New("cannot find target engine for switchover")
	// ErrSwitchOverTargetInternal indicates switchover execution failed due to runtime/internal reasons.
	ErrSwitchOverTargetInternal = errors.New("failed to switch over target")
)

var (
	// ErrExpansionInProgress indicates expansion cannot proceed because another
	// expansion operation is already running.
	ErrExpansionInProgress = errors.New("expansion is in progress")
	// ErrRestoringInProgress indicates expansion cannot proceed while restoring.
	ErrRestoringInProgress = errors.New("restoring is in progress")
	// ErrExpansionInvalidSize indicates an invalid target size for expansion.
	ErrExpansionInvalidSize = errors.New("invalid expansion size")
	// ErrAlreadyRestored indicates the requested backup has already been restored.
	ErrAlreadyRestored = errors.New("already restored backup")
)

type Lvol struct {
	sync.RWMutex

	Name       string
	UUID       string
	Alias      string
	SpecSize   uint64
	ActualSize uint64
	// Parent is the snapshot lvol name. <snapshot lvol name> consists of `<replica name>-snap-<snapshot name>`
	Parent string
	// Children is map[<snapshot lvol name>] rather than map[<snapshot name>]. <snapshot lvol name> consists of `<replica name>-snap-<snapshot name>`
	Children          map[string]*Lvol
	CreationTime      string
	UserCreated       bool
	SnapshotTimestamp string
	SnapshotChecksum  string
}

func ServiceBackingImageLvolToProtoBackingImageLvol(lvol *Lvol) *spdkrpc.Lvol {
	lvol.RLock()
	defer lvol.RUnlock()

	res := &spdkrpc.Lvol{
		Uuid:       lvol.UUID,
		Name:       lvol.Name,
		SpecSize:   lvol.SpecSize,
		ActualSize: lvol.ActualSize,
		// BackingImage has no parent
		Parent:       "",
		Children:     map[string]bool{},
		CreationTime: lvol.CreationTime,
		UserCreated:  false,
		// Use creation time instead
		SnapshotTimestamp: "",
	}

	for childLvolName := range lvol.Children {
		// For backing image, the children is map[<snapshot lvol name>]
		res.Children[childLvolName] = true
	}

	return res
}

func ServiceLvolToProtoLvol(replicaName string, lvol *Lvol) *spdkrpc.Lvol {
	if lvol == nil {
		return nil
	}
	res := &spdkrpc.Lvol{
		Uuid:              lvol.UUID,
		SpecSize:          lvol.SpecSize,
		ActualSize:        lvol.ActualSize,
		Parent:            GetSnapshotNameFromReplicaSnapshotLvolName(replicaName, lvol.Parent),
		Children:          map[string]bool{},
		CreationTime:      lvol.CreationTime,
		UserCreated:       lvol.UserCreated,
		SnapshotTimestamp: lvol.SnapshotTimestamp,
		SnapshotChecksum:  lvol.SnapshotChecksum,
	}

	if lvol.Name == replicaName {
		res.Name = types.VolumeHead
	} else {
		res.Name = GetSnapshotNameFromReplicaSnapshotLvolName(replicaName, lvol.Name)
	}

	for childLvolName := range lvol.Children {
		// spdkrpc.Lvol.Children is map[<snapshot name>] rather than map[<snapshot lvol name>]
		if childLvolName == replicaName {
			res.Children[types.VolumeHead] = true
		} else {
			res.Children[GetSnapshotNameFromReplicaSnapshotLvolName(replicaName, childLvolName)] = true
		}
	}

	return res
}

func BdevLvolInfoToServiceLvol(bdev *spdktypes.BdevInfo) *Lvol {
	svcLvol := &Lvol{
		Name:              spdktypes.GetLvolNameFromAlias(bdev.Aliases[0]),
		Alias:             bdev.Aliases[0],
		UUID:              bdev.UUID,
		SpecSize:          bdev.NumBlocks * uint64(bdev.BlockSize),
		ActualSize:        bdev.DriverSpecific.Lvol.NumAllocatedClusters * defaultClusterSize,
		Parent:            bdev.DriverSpecific.Lvol.BaseSnapshot,
		Children:          map[string]*Lvol{},
		CreationTime:      bdev.CreationTime,
		UserCreated:       bdev.DriverSpecific.Lvol.Xattrs[spdkclient.UserCreated] == strconv.FormatBool(true),
		SnapshotTimestamp: bdev.DriverSpecific.Lvol.Xattrs[spdkclient.SnapshotTimestamp],
		SnapshotChecksum:  bdev.DriverSpecific.Lvol.Xattrs[spdkclient.SnapshotChecksum],
	}

	// Need to further update this separately
	for _, childLvolName := range bdev.DriverSpecific.Lvol.Clones {
		svcLvol.Children[childLvolName] = nil
	}

	return svcLvol
}

func IsProbablyReplicaName(name string) bool {
	matched, _ := regexp.MatchString("^.+-r-[a-zA-Z0-9]{8}$", name)
	return matched
}

func GetBackingImageSnapLvolName(backingImageName string, lvsUUID string) string {
	return fmt.Sprintf("bi-%s-disk-%s", backingImageName, lvsUUID)
}

func GetBackingImageTempHeadLvolName(backingImageName string, lvsUUID string) string {
	return fmt.Sprintf("bi-%s-disk-%s-temp-head", backingImageName, lvsUUID)
}

func GetReplicaSnapshotLvolNamePrefix(replicaName string) string {
	return fmt.Sprintf("%s-snap-", replicaName)
}

func GetReplicaSnapshotLvolName(replicaName, snapshotName string) string {
	return fmt.Sprintf("%s%s", GetReplicaSnapshotLvolNamePrefix(replicaName), snapshotName)
}

func GetSnapshotNameFromReplicaSnapshotLvolName(replicaName, snapLvolName string) string {
	return strings.TrimPrefix(snapLvolName, GetReplicaSnapshotLvolNamePrefix(replicaName))
}

func IsReplicaLvol(replicaName, lvolName string) bool {
	return strings.HasPrefix(lvolName, fmt.Sprintf("%s-", replicaName)) || lvolName == replicaName
}

func IsReplicaSnapshotLvol(replicaName, lvolName string) bool {
	return strings.HasPrefix(lvolName, GetReplicaSnapshotLvolNamePrefix(replicaName))
}

func GenerateRebuildingSnapshotName() string {
	return fmt.Sprintf("%s-%s", RebuildingSnapshotNamePrefix, util.UUID()[:8])
}

func GenerateReplicaExpiredLvolName(replicaName string) string {
	return fmt.Sprintf("%s-%s-%s", replicaName, ReplicaExpiredLvolSuffix, util.UUID()[:8])
}

func GetReplicaRebuildingLvolName(replicaName string) string {
	return fmt.Sprintf("%s-%s", replicaName, ReplicaRebuildingLvolSuffix)
}

func IsRebuildingLvol(lvolName string) bool {
	return strings.HasSuffix(lvolName, ReplicaRebuildingLvolSuffix)
}

func IsReplicaExpiredLvol(replicaName, lvolName string) bool {
	return strings.HasPrefix(lvolName, fmt.Sprintf("%s-%s", replicaName, ReplicaExpiredLvolSuffix))
}

func GetReplicaNameFromRebuildingLvolName(lvolName string) string {
	return strings.TrimSuffix(lvolName, fmt.Sprintf("-%s", ReplicaRebuildingLvolSuffix))
}

func GetReplicaCloningLvolName(replicaName string) string {
	return fmt.Sprintf("%s-%s", replicaName, ReplicaCloningLvolSuffix)
}

func IsCloningLvol(lvolName string) bool {
	return strings.HasSuffix(lvolName, ReplicaCloningLvolSuffix)
}

func GetReplicaNameFromCloningLvolName(lvolName string) string {
	return strings.TrimSuffix(lvolName, fmt.Sprintf("-%s", ReplicaCloningLvolSuffix))
}

func GetTmpSnapNameForCloningLvol(replicaName string) string {
	return fmt.Sprintf("%s-%s-tmp", replicaName, ReplicaCloningLvolSuffix)
}

func GetNvmfEndpoint(nqn, ip string, port int32) string {
	return fmt.Sprintf("nvmf://%s:%d/%s", ip, port, nqn)
}

// ServiceClientFactory creates an SPDK gRPC client for the given address.
type ServiceClientFactory func(address string) (*client.SPDKClient, error)

// NewServiceClientFactory returns a ServiceClientFactory that uses the given TLS config.
// A nil tlsConfig produces plaintext connections (equivalent to GetServiceClient).
func NewServiceClientFactory(tlsConfig *tls.Config) ServiceClientFactory {
	if tlsConfig == nil {
		return GetServiceClient
	}
	return func(address string) (*client.SPDKClient, error) {
		ip, _, err := net.SplitHostPort(address)
		if err != nil {
			return nil, err
		}
		addr := net.JoinHostPort(ip, strconv.Itoa(types.SPDKServicePort))
		return client.NewSPDKClientWithTLSConfig(addr, tlsConfig)
	}
}

func GetServiceClient(address string) (*client.SPDKClient, error) {
	ip, _, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	// TODO: Can we use the fixed port
	addr := net.JoinHostPort(ip, strconv.Itoa(types.SPDKServicePort))

	// TODO: Can we share the clients in the whole server?
	return client.NewSPDKClient(addr)
}

func GetBdevMap(cli *spdkclient.Client) (map[string]*spdktypes.BdevInfo, error) {
	bdevList, err := cli.BdevGetBdevs("", 0)
	if err != nil {
		return nil, err
	}

	bdevMap := map[string]*spdktypes.BdevInfo{}
	for idx := range bdevList {
		bdev := &bdevList[idx]
		bdevType := spdktypes.GetBdevType(bdev)

		switch bdevType {
		case spdktypes.BdevTypeLvol:
			if len(bdev.Aliases) != 1 {
				continue
			}
			bdevMap[bdev.Aliases[0]] = bdev
		case spdktypes.BdevTypeRaid:
			fallthrough
		default:
			bdevMap[bdev.Name] = bdev
		}
	}

	return bdevMap, nil
}

func GetBdevLvolMap(cli *spdkclient.Client) (map[string]*spdktypes.BdevInfo, error) {
	return GetBdevLvolMapWithFilter(cli, func(*spdktypes.BdevInfo) bool { return true })
}

func GetBdevLvolMapWithFilter(cli *spdkclient.Client, filter func(*spdktypes.BdevInfo) bool) (map[string]*spdktypes.BdevInfo, error) {
	bdevList, err := cli.BdevLvolGetWithFilter("", 0, filter)
	if err != nil {
		return nil, err
	}

	bdevLvolMap := map[string]*spdktypes.BdevInfo{}
	for idx := range bdevList {
		bdev := &bdevList[idx]
		bdevType := spdktypes.GetBdevType(bdev)
		if bdevType != spdktypes.BdevTypeLvol {
			continue
		}
		if len(bdev.Aliases) != 1 {
			continue
		}
		lvolName := spdktypes.GetLvolNameFromAlias(bdev.Aliases[0])
		bdevLvolMap[lvolName] = bdev
	}

	return bdevLvolMap, nil
}

func GetNvmfSubsystemMap(cli *spdkclient.Client) (map[string]*spdktypes.NvmfSubsystem, error) {
	subsystemList, err := cli.NvmfGetSubsystems("", "")
	if err != nil {
		return nil, err
	}

	subsystemMap := map[string]*spdktypes.NvmfSubsystem{}
	for idx := range subsystemList {
		subsystem := &subsystemList[idx]
		subsystemMap[subsystem.Nqn] = subsystem
	}

	return subsystemMap, nil
}

type BackupCreateInfo struct {
	BackupName     string
	IsIncremental  bool
	ReplicaAddress string
}

func generateNGUID(name string) string {
	nguid := uuid.NewSHA1(uuid.NameSpaceOID, []byte(name))
	return hex.EncodeToString(nguid[:]) // 32-char hex

}

// generateNsUUID creates a deterministic UUID for an NVMe namespace.
// Uses a different UUID namespace (URL) than generateNGUID (OID) to ensure
// the UUID and NGUID values differ while remaining stable for the same input.
func generateNsUUID(name string) string {
	nsUUID := uuid.NewSHA1(uuid.NameSpaceURL, []byte(name))
	return nsUUID.String() // standard UUID format: 8-4-4-4-12
}

// getEngineCntlid derives a unique NVMe controller ID from the engine name.
// Engine names have the format "{volumeName}-e-{ordinal}", where ordinal is
// 0, 1, 2, etc. The CNTLID must be unique per subsystem NQN to avoid
// "Duplicate cntlid" errors when the host connects to multiple SPDK targets
// sharing the same NQN for NVMe multipath.
func getEngineCntlid(engineName string) uint16 {
	parts := strings.Split(engineName, "-")
	if len(parts) > 0 {
		if ordinal, err := strconv.Atoi(parts[len(parts)-1]); err == nil {
			return uint16(ordinal + 1) // CNTLID must be >= 1
		}
	}
	return 1 // fallback
}

// CNTLID range allocation for an engine's NVMe-oF subsystem.
//
// SPDK enforces (maxCntlid - minCntlid + 1) as the maximum number of
// controllers a subsystem may hold at once. A subsystem must have room for the
// one live host plus the controllers that transiently pile up while a kernel
// initiator reconnects: it retries every --reconnect-delay seconds while a
// stale controller is only reaped on keep-alive timeout. If the window is too
// small a recoverable disconnect becomes a permanent wedge — SPDK logs
// "Reached max simultaneous ctrlrs" and every subsequent connect is rejected —
// so each window is deliberately large.
//
// At most two targets expose the same NQN simultaneously: the two sides of a
// live migration / engine upgrade. GenerateEngineNameForVolume increments the
// engine ordinal on every replacement, so those two targets always carry
// *consecutive* ordinals. Mapping each ordinal to a distinct window
// (ordinal mod cntlidWindowSlots, which must be >= 2) guarantees the two
// concurrent targets never share a cntlid. Every window starts at
// cntlidRangeBase, above the legacy pre-windowing scheme (cntlid..cntlid+3,
// near 1), so a rolling upgrade from an old binary stays disjoint as well.
//
// Bounds check: the highest window is cntlidRangeBase + (cntlidWindowSlots-1)*
// cntlidWindowSize + cntlidWindowSize = 1000 + 3*16000 + 16000 = 65000, within
// the uint16 / SPDK valid cntlid space (<= 0xffef).
const (
	cntlidRangeBase   uint16 = 1000
	cntlidWindowSize  uint16 = 16000
	cntlidWindowSlots uint16 = 4
)

func getEngineCntlidRange(engineName string) (uint16, uint16) {
	slot := (getEngineCntlid(engineName) - 1) % cntlidWindowSlots
	lo := cntlidRangeBase + slot*cntlidWindowSize + 1
	return lo, lo + cntlidWindowSize - 1
}

// envIntOrDefault reads an integer tunable from the environment, falling back
// to def when unset, empty, or unparseable. Used by the transport/SPDK opts
// tuning so operators can override defaults per IM pod without a rebuild.
func envIntOrDefault(name string, def int) int {
	raw, ok := os.LookupEnv(name)
	if !ok || raw == "" {
		return def
	}
	v, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil {
		return def
	}
	return v
}

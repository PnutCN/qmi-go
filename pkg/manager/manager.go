package manager

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iniwex5/qmi-go/pkg/netcfg"
	"github.com/iniwex5/qmi-go/pkg/qmi"
	"github.com/warthog618/sms"
	"github.com/warthog618/sms/encoding/tpdu"
	"github.com/warthog618/sms/encoding/ucs2"
)

// ============================================================================
// Connection State Machine / 连接状态机
// ============================================================================

type State int

const (
	StateDisconnected State = iota // Disconnected / 已断开
	StateConnecting                // Connecting / 连接中
	StateConnected                 // Connected / 已连接
	StateStopping                  // Stopping / 正在停止
)

func (s State) String() string {
	switch s {
	case StateDisconnected:
		return "disconnected"
	case StateConnecting:
		return "connecting"
	case StateConnected:
		return "connected"
	case StateStopping:
		return "stopping"
	default:
		return "unknown"
	}
}

// ============================================================================
// Configuration / 配置
// ============================================================================

type DataPlanePolicy int

const (
	DataPlanePolicyEager DataPlanePolicy = iota
	DataPlanePolicyLazy
	DataPlanePolicyDisabled
)

type Config struct {
	Device          ModemDevice // Modem device info / Modem 设备信息
	APN             string      // APN (Access Point Name) / APN（接入点名称）
	Username        string      // Authentication username / 认证用户名
	Password        string      // Authentication password / 认证密码
	AuthType        uint8       // 0=none, 1=PAP, 2=CHAP, 3=PAP|CHAP / 认证类型
	DataMTUv4       int         // 网络未给MTU时的默认数据IPv4回落；0不声明。
	DataMTUv6       int         // 与IPv4独立，不能拿旧mtu字段自动补给IPv6。
	EnableIPv4      bool        // Enable IPv4 / 启用 IPv4
	EnableIPv6      bool        // Enable IPv6 / 启用 IPv6
	PINCode         string      // SIM PIN code / SIM 卡 PIN 码
	AutoReconnect   bool        // Automatically reconnect on disconnect / 断开后自动重连
	NoRoute         bool        // Don't add default route (useful for debugging) / 不添加默认路由 (用于调试)
	NoDNS           bool        // Don't configure DNS (useful for debugging) / 不配置DNS (用于调试)
	DisableWMSInd   bool        // Disable WMS indications (Event Report) / 禁用 WMS 指示 (事件报告)
	DisableIMSAInd  bool        // Disable IMSA indications / 禁用 IMSA 指示
	DisableVOICEInd bool        // Disable VOICE indications / 禁用 VOICE 指示

	ProfileIndex uint8 // PDN Profile 索引 (对应 -n 参数, 默认 0 表示使用模组默认 Profile)
	// DataPlane declares the topology intent for this Manager.
	DataPlane DataPlaneSpec
	NoDial    bool // Only open QMI services, don't perform WDS dialing / 仅打开 QMI 服务, 不进行 WDS 拨号

	DataPlanePolicy DataPlanePolicy // Data-plane service allocation policy / 数据面服务分配策略
	Timeouts        TimeoutConfig
	RetryPolicy     RetryPolicy
	HealthPolicy    HealthPolicy
	EventPolicy     EventPolicy
	RecoveryPolicy  RecoveryPolicy
	ClientOptions   qmi.ClientOptions
}

type TimeoutConfig struct {
	Init               time.Duration
	Dial               time.Duration
	SIMCheck           time.Duration
	StatusCheck        time.Duration
	Stop               time.Duration
	IndicationRegister time.Duration
}

type RetryPolicy struct {
	ReconnectDelays []time.Duration
	ReinitDelays    []time.Duration
	RadioResetAfter int
}

type HealthPolicy struct {
	FullCheckInterval     time.Duration
	IndicationDebounce    time.Duration
	IPConsistencyInterval time.Duration
}

type EventPolicy struct {
	CallbackQueueSize int
}

type RecoveryPolicy struct {
	DisableServiceTimeoutRecovery bool
	ServiceTimeoutThreshold       int
	ServiceTimeoutWindow          time.Duration
	ServiceRecoverCooldown        time.Duration
	MaxRecoverAttempts            int           // >0 时，核心恢复连续重试超过该次数即放弃并发终态事件；0 = 无限（默认，向后兼容）
	MaxRecoverElapsed             time.Duration // >0 时，自首次恢复失败起超过该时长即放弃并发终态事件；0 = 不启用（默认）
}

type ManagerStats struct {
	StatusChecks             uint64
	DebouncedChecks          uint64
	ReconnectScheduled       uint64
	StaleTimerIgnored        uint64
	ResetEvents              uint64
	ResetCoalesced           uint64
	RecoverAttempts          uint64
	RecoverSuccess           uint64
	RecoverBackoffMs         uint64
	ServiceTimeouts          uint64
	ServiceTimeoutRecoveries uint64
}

// ============================================================================
// Manager - Core connection manager / 核心连接管理器
// ============================================================================

type Manager struct {
	cfg Config
	log Logger

	// QMI services / QMI服务
	client *qmi.Client
	wds    *qmi.WDSService
	wdsV6  *qmi.WDSService // Separate WDS for IPv6 / 用于IPv6的独立WDS服务
	nas    *qmi.NASService
	dms    *qmi.DMSService
	uim    *qmi.UIMService
	wda    *qmi.WDAService
	wms    *qmi.WMSService // SMS
	ims    *qmi.IMSService
	imsa   *qmi.IMSAService
	imsp   *qmi.IMSPService
	voice  *qmi.VOICEService

	// Connection handles / 连接句柄
	handleV4 uint32
	handleV6 uint32

	// State
	mu                sync.RWMutex
	dataConfigMu      sync.Mutex // serializes data-config replacement with its disconnect/redial sequence
	dataOpMu          sync.Mutex // serializes the actual dial/teardown operation with event-loop work
	state             State
	settings          *qmi.RuntimeSettings
	controlReady      bool
	controlReadyStage string
	controlReadySince time.Time
	coreReady         bool
	coreReadyStage    string
	coreReadyLastErr  string
	coreReadySince    time.Time
	desiredConnection bool
	// 默认数据配置的卡级租约；换卡取消后自动重连也不得复用旧凭据。
	defaultDataGuard        func() bool
	defaultDataVerify       func(context.Context) error
	defaultDataExplicitAuth bool
	defaultDataDial         func(context.Context) error // 夹具截住宿主配置；默认仍跑真实完整建链。
	// reconfiguringData suppresses automatic reconnect scheduling while a
	// transactional APN/IP-family replacement is disconnecting and redialing.
	// Without this guard a failed redial can enqueue an event using the new
	// config before the caller has a chance to restore the old one.
	reconfiguringData bool
	// connectedDataPlaneGeneration is the DataPlaneSnapshot.Generation the
	// default connection was last dialed against. A QMAP mux binding can
	// only be set before StartNetworkInterface, so an already-established
	// connection cannot be migrated to a new mux in place -- see
	// redialIfDataPlaneGenerationChanged.
	connectedDataPlaneGeneration uint64

	// Event handling
	// Event handling / 事件处理
	ctx           context.Context
	cancel        context.CancelFunc
	wg            sync.WaitGroup
	eventCh       chan internalEvent
	eventQueueMu  sync.Mutex
	pendingEvents uint32        // Coalesced overflow bitmask drained by eventLoop / 事件队列满时合并挂起的事件位图
	eventWakeCh   chan struct{} // Cap-1 wakeup channel for pendingEvents / 唤醒 eventLoop 消费合并事件的信号通道
	events        *EventEmitter // External event callbacks / 外部事件回调

	// Reconnection / 重连相关
	retryCount         int
	retryDelays        []time.Duration
	reinitDelays       []time.Duration
	isRotating         bool // Flag to suppress status checks during IP rotation / 标志位: IP轮换期间抑制状态检查
	recoverCount       int
	recoverFirstFailAt time.Time // 本轮连续恢复失败的首次时间，用于 MaxRecoverElapsed 判据
	lastIPCheck        time.Time

	// Internal notification / 内部通知
	regNotify chan bool // For fast registration detection / 用于快速注册检测

	// 多路拨号 (QMAP) / Multi-PDN
	muxIface     string // QMAP 绑定后的虚拟网卡名 (如 qmimux0)
	masterIface  string // 当前物理主设备名，仅供 sysfs add_mux/del_mux/raw_ip 使用
	dataPlane    dataPlaneController
	dataPlaneOps dataPlaneOps
	pdnOps       pdnOps
	netcfgOps    netcfgOps
	// imsProbeSlot serializes temporary IMS WDS calls without serializing
	// unrelated QMI operations. The probe is a real modem data call, so two
	// concurrent probes must not race the modem's duplicate-call matching.
	imsProbeSlot    chan struct{}
	imsProbeWG      sync.WaitGroup
	imsProbeCancel  context.CancelFunc
	imsProbeBlocked bool

	timerMu                 sync.Mutex
	scheduledTimers         map[*time.Timer]struct{}
	targetedCheckScheduled  bool
	postRegRefreshScheduled bool
	postRegRefreshLastAt    time.Time
	modemResetMu            sync.Mutex
	modemResetRecovering    bool
	modemResetPending       bool
	modemResetEnqueuedAt    time.Time
	modemResetDedupWindow   time.Duration
	modemResetQuietWindow   time.Duration
	uimRecoveryMu           sync.Mutex
	dmsRecoveryMu           sync.Mutex
	nasRecoveryMu           sync.Mutex
	wmsRecoveryMu           sync.Mutex
	wmsReplayMu             sync.Mutex
	voiceRecoveryMu         sync.Mutex
	imsRecoveryMu           sync.Mutex
	imsaRecoveryMu          sync.Mutex
	uimLastRecoverSignal    time.Time
	uimRecoverCooldown      time.Duration
	wmsReplayInProgress     bool
	serviceTimeoutMu        sync.Mutex
	serviceTimeoutFailures  map[serviceTimeoutKey]serviceTimeoutWindow

	globalTimeoutMu       sync.Mutex
	globalTimeoutServices map[string]time.Time
	globalTimeoutStormAt  time.Time

	// SMS recovery state / 短信恢复状态
	lastKnownGoodRoutes        *qmi.WMSRouteConfig
	wmsTransportStatus         qmi.WMSTransportNetworkRegistration
	wmsTransportKnown          bool
	wmsTransportUnsupported    bool
	wmsTransportQueryError     string
	wmsLastTransportWarn       string
	wmsLastTransportWarnAt     time.Time
	wmsRoutesKnown             bool
	wmsLastNASRegistered       bool
	wmsLastNASRegisteredKnown  bool
	wmsReadinessRefreshPending bool

	// Test hooks / 测试注入点
	querySignalStrength               func(ctx context.Context) (*qmi.SignalStrength, error)
	queryServingSystem                func(ctx context.Context) (*qmi.ServingSystem, error)
	queryPacketServiceState           func(ctx context.Context) (qmi.ConnectionStatus, error)
	queryExistingPacketServiceState   func(ctx context.Context, wds *qmi.WDSService) (qmi.ConnectionStatus, error)
	stopExistingDataCall              func(ctx context.Context, wds *qmi.WDSService) error
	closeWDSService                   func(wds *qmi.WDSService) error
	registerWMSEventReport            func(ctx context.Context) error
	registerWMSIndications            func(ctx context.Context, reportTransportNetworkRegistration bool) error
	registerNASIndications            func(ctx context.Context, cfg qmi.NASIndicationRegistration) error
	registerUIMIndications            func(ctx context.Context) (uint32, error)
	registerVOICEIndications          func(ctx context.Context, cfg qmi.VoiceIndicationRegistration) error
	registerIMSAIndications           func(ctx context.Context, cfg qmi.IMSAIndicationRegistration) error
	queryWMSTransportState            func(ctx context.Context) (qmi.WMSTransportNetworkRegistration, error)
	queryWMSRoutes                    func(ctx context.Context) (*qmi.WMSRouteConfig, error)
	setWMSRoutes                      func(ctx context.Context, routes []qmi.WMSRoute, transferStatusReportToClient bool) error
	queryWMSSMSC                      func(ctx context.Context) (string, error)
	queryNASRegistered                func(ctx context.Context) (bool, error)
	afterFunc                         func(time.Duration, func()) *time.Timer
	ensureUIMServiceHook              func() (*qmi.UIMService, error)
	rebindUIMServiceHook              func(reason string) (*qmi.UIMService, error)
	ensureDMSServiceHook              func() (*qmi.DMSService, error)
	rebindDMSServiceHook              func(reason string) (*qmi.DMSService, error)
	ensureNASServiceHook              func() (*qmi.NASService, error)
	rebindNASServiceHook              func(reason string) (*qmi.NASService, error)
	ensureWMSServiceHook              func() (*qmi.WMSService, error)
	rebindWMSServiceHook              func(reason string) (*qmi.WMSService, error)
	ensureVOICEServiceHook            func() (*qmi.VOICEService, error)
	rebindVOICEServiceHook            func(reason string) (*qmi.VOICEService, error)
	ensureIMSServiceHook              func() (*qmi.IMSService, error)
	rebindIMSServiceHook              func(reason string) (*qmi.IMSService, error)
	ensureIMSAServiceHook             func() (*qmi.IMSAService, error)
	rebindIMSAServiceHook             func(reason string) (*qmi.IMSAService, error)
	openLogicalChannelHook            func(ctx context.Context, slot uint8, aid []byte) (byte, error)
	closeLogicalChannelHook           func(ctx context.Context, slot uint8, channel uint8) error
	sendAPDUHook                      func(ctx context.Context, slot uint8, channel uint8, command []byte) ([]byte, error)
	uimAuthenticateHook               func(ctx context.Context, sessionType uint8, aid []byte, authContext uint8, data []byte) (*qmi.UIMAuthenticateResult, error)
	newWDSService                     func(ctx context.Context, client *qmi.Client) (*qmi.WDSService, error)
	imsProbeOps                       imsProbeOps
	newNASService                     func(ctx context.Context, client *qmi.Client) (*qmi.NASService, error)
	newDMSService                     func(ctx context.Context, client *qmi.Client) (*qmi.DMSService, error)
	newUIMService                     func(ctx context.Context, client *qmi.Client) (*qmi.UIMService, error)
	newWDAService                     func(ctx context.Context, client *qmi.Client) (*qmi.WDAService, error)
	newWMSService                     func(ctx context.Context, client *qmi.Client) (*qmi.WMSService, error)
	newVOICEService                   func(ctx context.Context, client *qmi.Client) (*qmi.VOICEService, error)
	newIMSService                     func(ctx context.Context, client *qmi.Client) (*qmi.IMSService, error)
	newIMSAService                    func(ctx context.Context, client *qmi.Client) (*qmi.IMSAService, error)
	enableRawIPHook                   func(ctx context.Context) error
	getDataFormatFn                   func(ctx context.Context) (*qmi.DataFormat, error)
	setDataFormatFn                   func(ctx context.Context, f qmi.DataFormat) error
	onWMSRebindReplayHook             func(reason string)
	openClientAndAllocateServicesHook func(context.Context) error
	checkSIMHook                      func() error
	getICCIDStrictHook                func(ctx context.Context) (string, error)
	getIMSIStrictHook                 func(ctx context.Context) (string, error)

	statusChecks             atomic.Uint64
	debouncedChecks          atomic.Uint64
	reconnectScheduled       atomic.Uint64
	staleTimerIgnored        atomic.Uint64
	resetEvents              atomic.Uint64
	resetCoalesced           atomic.Uint64
	recoverAttempts          atomic.Uint64
	recoverSuccess           atomic.Uint64
	recoverBackoffMs         atomic.Uint64
	serviceTimeouts          atomic.Uint64
	serviceTimeoutRecoveries atomic.Uint64

	// 设备状态快照（由 NAS Indication 事件驱动，供上层零 IPC 读取）
	snapshot DeviceSnapshot

	// cardAccess protects DMS/UIM card operations from the IMS PDN bring-up
	// window. IMS AKA APDU operations deliberately remain outside this gate.
	cardAccess cardAccessGate
}

// internalEvent represents an internal event for the manager's event loop. / internalEvent 表示管理器事件循环的内部事件。
type internalEvent int

const (
	eventStart                internalEvent = iota // Start connection / 开始连接
	eventStop                                      // Stop connection / 停止连接
	eventCheckFull                                 // Periodic full status check / 周期性完整状态检查
	eventCheckTargeted                             // Debounced targeted status check / 去抖后的定向状态检查
	eventPacketStatusChanged                       // Packet service status changed indication / 数据包服务状态改变指示
	eventServingSystemChanged                      // Serving system changed indication / 服务系统改变指示
	eventModemReset                                // Modem reset indication / Modem重置指示
)

var defaultRetryDelays = []time.Duration{
	5 * time.Second,
	10 * time.Second,
	20 * time.Second,
	40 * time.Second,
	60 * time.Second,
}

var defaultReinitDelays = []time.Duration{
	2 * time.Second,
	4 * time.Second,
	8 * time.Second,
	16 * time.Second,
	32 * time.Second,
}

var defaultTimeouts = TimeoutConfig{
	Init:               10 * time.Second,
	Dial:               30 * time.Second,
	SIMCheck:           10 * time.Second,
	StatusCheck:        5 * time.Second,
	Stop:               3 * time.Second,
	IndicationRegister: 5 * time.Second,
}

var defaultHealthPolicy = HealthPolicy{
	FullCheckInterval:     15 * time.Second,
	IndicationDebounce:    500 * time.Millisecond,
	IPConsistencyInterval: 60 * time.Second,
}

var defaultEventPolicy = EventPolicy{
	CallbackQueueSize: 128,
}

const defaultUIMRecoverCooldown = 30 * time.Second
const defaultServiceTimeoutThreshold = 5
const defaultServiceTimeoutWindow = 10 * time.Minute
const defaultModemResetDedupWindow = 1 * time.Second
const defaultModemResetQuietWindow = 1 * time.Second
const defaultPostRegRefreshDelay = 800 * time.Millisecond
const defaultPostRegRefreshTimeout = 4 * time.Second
const defaultPostRegRefreshCooldown = 2 * time.Second
const recoverBackoffBase = 500 * time.Millisecond
const recoverBackoffMax = 15 * time.Second
const recoverBackoffJitterRatio = 0.2

// fullCheckJitterRatio 是健康检查周期 (HealthPolicy.FullCheckInterval) 每次重新调度时
// 附加的随机抖动比例。多个 Manager 实例（如双模组共用同一个 qmi-proxy 时）若各自的
// 检查周期固定且启动时间相近，会长期保持锁相，导致周期性同时向 proxy 发起突发请求；
// 每次 tick 后用新的随机间隔重新调度，能持续打散这种对齐，而不只是一次性错开。
const fullCheckJitterRatio = 0.2

var (
	smsReadyWaitTimeout   = 8 * time.Second
	smsReadyPollInterval  = 500 * time.Millisecond
	transportWarnCooldown = 30 * time.Second
)

type wmsRefreshOptions struct {
	includeRoutes    bool
	includeTransport bool
	allowRouteReplay bool
	emitSummary      bool
	quiet            bool
	reason           string
}

func normalizeConfig(cfg Config) Config {
	if cfg.Timeouts.Init <= 0 {
		cfg.Timeouts.Init = defaultTimeouts.Init
	}
	if cfg.Timeouts.Dial <= 0 {
		cfg.Timeouts.Dial = defaultTimeouts.Dial
	}
	if cfg.Timeouts.SIMCheck <= 0 {
		cfg.Timeouts.SIMCheck = defaultTimeouts.SIMCheck
	}
	if cfg.Timeouts.StatusCheck <= 0 {
		cfg.Timeouts.StatusCheck = defaultTimeouts.StatusCheck
	}
	if cfg.Timeouts.Stop <= 0 {
		cfg.Timeouts.Stop = defaultTimeouts.Stop
	}
	if cfg.Timeouts.IndicationRegister <= 0 {
		cfg.Timeouts.IndicationRegister = defaultTimeouts.IndicationRegister
	}

	if len(cfg.RetryPolicy.ReconnectDelays) == 0 {
		cfg.RetryPolicy.ReconnectDelays = append([]time.Duration(nil), defaultRetryDelays...)
	}
	if len(cfg.RetryPolicy.ReinitDelays) == 0 {
		cfg.RetryPolicy.ReinitDelays = append([]time.Duration(nil), defaultReinitDelays...)
	}
	if cfg.RetryPolicy.RadioResetAfter <= 0 {
		cfg.RetryPolicy.RadioResetAfter = 3
	}

	if cfg.HealthPolicy.FullCheckInterval <= 0 {
		cfg.HealthPolicy.FullCheckInterval = defaultHealthPolicy.FullCheckInterval
	}
	if cfg.HealthPolicy.IndicationDebounce <= 0 {
		cfg.HealthPolicy.IndicationDebounce = defaultHealthPolicy.IndicationDebounce
	}
	if cfg.HealthPolicy.IPConsistencyInterval <= 0 {
		cfg.HealthPolicy.IPConsistencyInterval = defaultHealthPolicy.IPConsistencyInterval
	}

	if cfg.EventPolicy.CallbackQueueSize <= 0 {
		cfg.EventPolicy.CallbackQueueSize = defaultEventPolicy.CallbackQueueSize
	}
	if cfg.RecoveryPolicy.ServiceTimeoutThreshold <= 0 {
		cfg.RecoveryPolicy.ServiceTimeoutThreshold = defaultServiceTimeoutThreshold
	}
	if cfg.RecoveryPolicy.ServiceTimeoutWindow <= 0 {
		cfg.RecoveryPolicy.ServiceTimeoutWindow = defaultServiceTimeoutWindow
	}
	if cfg.RecoveryPolicy.ServiceRecoverCooldown <= 0 {
		cfg.RecoveryPolicy.ServiceRecoverCooldown = defaultUIMRecoverCooldown
	}
	defaultClientOpts := qmi.DefaultClientOptions()
	if cfg.ClientOptions.ReadDeadline <= 0 {
		cfg.ClientOptions.ReadDeadline = defaultClientOpts.ReadDeadline
	}
	if cfg.ClientOptions.DefaultRequestTimeout <= 0 {
		cfg.ClientOptions.DefaultRequestTimeout = defaultClientOpts.DefaultRequestTimeout
	}
	if cfg.ClientOptions.TxQueueSize <= 0 {
		cfg.ClientOptions.TxQueueSize = defaultClientOpts.TxQueueSize
	}
	if cfg.ClientOptions.IndicationQueueSize <= 0 {
		cfg.ClientOptions.IndicationQueueSize = defaultClientOpts.IndicationQueueSize
	}
	if cfg.ClientOptions.ProxyPath == "" {
		cfg.ClientOptions.ProxyPath = defaultClientOpts.ProxyPath
	}
	if cfg.ClientOptions.ProxyExecutable == "" {
		cfg.ClientOptions.ProxyExecutable = defaultClientOpts.ProxyExecutable
	}
	if cfg.ClientOptions.ProxyOpenTimeout <= 0 {
		cfg.ClientOptions.ProxyOpenTimeout = defaultClientOpts.ProxyOpenTimeout
	}
	if !cfg.ClientOptions.SyncOnOpen &&
		cfg.ClientOptions.ReadDeadline == defaultClientOpts.ReadDeadline &&
		cfg.ClientOptions.DefaultRequestTimeout == defaultClientOpts.DefaultRequestTimeout &&
		cfg.ClientOptions.TxQueueSize == defaultClientOpts.TxQueueSize &&
		cfg.ClientOptions.IndicationQueueSize == defaultClientOpts.IndicationQueueSize {
		cfg.ClientOptions.SyncOnOpen = defaultClientOpts.SyncOnOpen
	}
	return cfg
}

// New creates a new connection manager / New 创建新的连接管理器
// logger is optional, if nil a default logger will be used / logger 是可选的，如果为 nil 则使用默认日志器
func New(cfg Config, logger Logger) *Manager {
	cfg = normalizeConfig(cfg)
	if logger == nil {
		logger = NewNopLogger()
	}
	baseLog := logger.WithField("iface", cfg.Device.NetInterface)
	if cfg.ClientOptions.Logf == nil {
		clientLog := baseLog.WithField("component", "qmi_client")
		cfg.ClientOptions.Logf = func(level qmi.ClientLogLevel, format string, args ...any) {
			switch level {
			case qmi.ClientLogLevelWarn:
				clientLog.Warnf(format, args...)
			case qmi.ClientLogLevelError:
				clientLog.Errorf(format, args...)
			default:
				clientLog.Debugf(format, args...)
			}
		}
	}

	return &Manager{
		cfg:                   cfg,
		log:                   baseLog,
		retryDelays:           append([]time.Duration(nil), cfg.RetryPolicy.ReconnectDelays...),
		reinitDelays:          append([]time.Duration(nil), cfg.RetryPolicy.ReinitDelays...),
		eventCh:               make(chan internalEvent, 16),
		eventWakeCh:           make(chan struct{}, 1),
		events:                NewEventEmitterWithQueueSize(cfg.EventPolicy.CallbackQueueSize),
		scheduledTimers:       make(map[*time.Timer]struct{}),
		modemResetDedupWindow: defaultModemResetDedupWindow,
		modemResetQuietWindow: defaultModemResetQuietWindow,
		uimRecoverCooldown:    cfg.RecoveryPolicy.ServiceRecoverCooldown,
	}
}

// Start initializes and starts the connection manager / Start 初始化并启动连接管理器
func (m *Manager) Start() error {
	if err := m.StartCoreContext(context.Background()); err != nil {
		return err
	}

	if !m.cfg.NoDial {
		m.mu.Lock()
		stopping := m.state == StateStopping
		if !stopping {
			m.desiredConnection = true
		}
		m.mu.Unlock()
		if !stopping {
			m.enqueueEvent(eventStart)
		}
	} else {
		m.log.Info("NoDial mode enabled, core started without initial connection")
	}

	return nil
}

// StartCore initializes the QMI core services without starting a data call.
func (m *Manager) StartCore() error {
	return m.StartCoreContext(context.Background())
}

// StartCoreContext initializes the QMI core services without starting a data call.
func (m *Manager) StartCoreContext(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	m.mu.Lock()
	if m.coreReady || m.state != StateDisconnected {
		m.mu.Unlock()
		return fmt.Errorf("manager already started")
	}
	// A previous failed start or an intentional Stop leaves cleanup's probe
	// barrier closed. A fresh core start creates a new lifecycle epoch.
	m.imsProbeBlocked = false
	m.state = StateConnecting
	m.desiredConnection = false
	m.mu.Unlock()

	openErr := error(nil)
	if m.openClientAndAllocateServicesHook != nil {
		openErr = m.openClientAndAllocateServicesHook(ctx)
	} else {
		openErr = m.openClientAndAllocateServices(ctx)
	}
	if openErr != nil {
		m.cleanup()
		m.setState(StateDisconnected)
		return openErr
	}
	m.mu.Lock()
	m.markControlReadyLocked("start_control_ready")
	m.mu.Unlock()

	// Check SIM status / 检查SIM卡状态
	if err := m.checkSIM(); err != nil {
		m.log.WithError(err).Warn("SIM check failed")
		// Continue anyway - might work / 继续尝试，也许能工作
	}

	// Start event loop / 启动事件循环
	loopCtx, loopCancel := context.WithCancel(context.Background())
	m.mu.Lock()
	m.ctx = loopCtx
	m.cancel = loopCancel
	m.mu.Unlock()
	m.resetEventQueue()
	m.stopScheduledTimers()
	m.wg.Add(2)
	go m.eventLoop()
	go m.indicationHandler()

	m.mu.Lock()
	m.markCoreReadyLocked("start_core_ready")
	m.mu.Unlock()
	m.setState(StateDisconnected)
	m.log.Info("QMI core started")

	// 在底层 QMI 就绪后立即在后台异步全量加载设备标识。
	m.PreWarmIdentities(true)

	return nil
}

// Stop gracefully stops the connection manager / Stop 优雅停止连接管理器
func (m *Manager) Stop() error {
	// Serialize the state transition with ReconfigureDataConfig. The lock is
	// intentionally held only while marking the manager stopping; keeping it
	// across event-loop cleanup would deadlock eventStop's data operation.
	m.dataConfigMu.Lock()
	m.mu.Lock()
	wasStopping := m.state == StateStopping
	wasInactive := !m.coreReady && m.state == StateDisconnected
	m.desiredConnection = false
	if !wasStopping {
		m.state = StateStopping
	}
	cancel := m.cancel
	m.mu.Unlock()
	m.dataConfigMu.Unlock()

	m.log.Info("Stopping connection manager...")
	m.stopScheduledTimers()
	if cancel != nil {
		cancel()
	}
	// Drain temporary IMS calls before eventStop can disconnect the shared
	// default data call. cleanup() repeats the barrier before client teardown.
	m.blockIMSProbes()

	if !wasStopping && !wasInactive && m.eventCh != nil {
		select {
		case m.eventCh <- eventStop:
		default:
			m.log.Warn("Internal event queue is full while stopping; continuing shutdown")
		}
	}

	// Wait for loops to finish / 等待循环结束
	m.wg.Wait()

	m.resetEventQueue()
	m.cleanup()
	if m.events != nil {
		m.events.Close()
	}
	m.setState(StateDisconnected)
	m.log.Info("Connection manager stopped")
	return nil
}

// Connect establishes a data call on top of an already-started QMI core.
func (m *Manager) Connect() error {
	m.mu.Lock()
	if !m.coreReady {
		m.mu.Unlock()
		return fmt.Errorf("manager core not started")
	}
	if m.state == StateStopping {
		m.mu.Unlock()
		return fmt.Errorf("manager is stopping")
	}
	if m.state == StateConnected {
		m.desiredConnection = true
		m.mu.Unlock()
		return nil
	}
	if m.state == StateConnecting {
		m.desiredConnection = true
		m.mu.Unlock()
		return nil
	}
	m.desiredConnection = true
	m.mu.Unlock()

	return m.doConnect()
}

// Disconnect tears down the current data call but keeps the QMI core available.
func (m *Manager) Disconnect() error {
	m.mu.Lock()
	if !m.coreReady {
		m.mu.Unlock()
		return fmt.Errorf("manager core not started")
	}
	if m.state == StateStopping {
		m.mu.Unlock()
		return fmt.Errorf("manager is stopping")
	}
	m.desiredConnection = false
	hasData := m.handleV4 != 0 || m.handleV6 != 0 || m.state == StateConnected || m.state == StateConnecting
	m.mu.Unlock()

	if !hasData {
		return nil
	}

	m.doDisconnect()
	return nil
}

func (m *Manager) ResetExistingDataConnection(ctx context.Context) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	coreReady := m.coreReady
	wds := m.wds

	if !coreReady || m.client == nil {
		return false, ErrServiceNotReady("qmi-core")
	}

	temporaryWDS := false
	if wds == nil {
		var err error
		wds, err = m.createWDSService(ctx)
		if err != nil {
			return false, fmt.Errorf("allocate WDS client for existing data cleanup: %w", err)
		}
		temporaryWDS = true
	}
	if temporaryWDS {
		defer func() {
			if err := m.closeTemporaryWDSService(wds); err != nil {
				m.log.WithError(err).Warn("Failed to release temporary WDS client after existing data cleanup")
			}
		}()
	}

	status, err := m.queryExistingPacketServiceStatus(ctx, wds)
	if err != nil {
		return false, fmt.Errorf("query existing packet service status: %w", err)
	}
	if !packetServiceStatusHasDataCall(status) {
		return false, nil
	}

	if err := m.stopExistingPacketDataCall(ctx, wds); err != nil {
		return false, fmt.Errorf("stop existing qmi data call: %w", err)
	}

	status, err = m.queryExistingPacketServiceStatus(ctx, wds)
	if err != nil {
		return false, fmt.Errorf("verify existing packet service status after stop: %w", err)
	}
	if packetServiceStatusHasDataCall(status) {
		return false, fmt.Errorf("existing qmi data call still connected after stop: %s", status.String())
	}

	m.handleV4 = 0
	m.handleV6 = 0
	m.settings = nil
	m.desiredConnection = false
	if m.state == StateConnected || m.state == StateConnecting {
		m.log.Infof("State: %s -> %s", m.state, StateDisconnected)
		m.state = StateDisconnected
	}
	return true, nil
}

// State returns the current connection state / State 返回当前的连接状态
func (m *Manager) State() State {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.state
}

// IsCoreReady reports whether the QMI core services are initialized.
func (m *Manager) IsCoreReady() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.coreReady
}

// IsControlReady reports whether QMI client/services are initialized.
// It can be true while SIM identity is still converging.
func (m *Manager) IsControlReady() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.controlReady
}

func (m *Manager) markControlReadyLocked(stage string) {
	now := time.Now()
	m.controlReady = true
	if stage == "" {
		stage = "control_ready"
	}
	m.controlReadyStage = stage
	m.controlReadySince = now
}

func (m *Manager) markControlNotReadyLocked(stage string) {
	now := time.Now()
	m.controlReady = false
	if stage != "" {
		m.controlReadyStage = stage
	}
	if m.controlReadyStage == "" {
		m.controlReadyStage = "control_not_ready"
	}
	if m.controlReadySince.IsZero() || stage != "" {
		m.controlReadySince = now
	}
}

func (m *Manager) markCoreReadyLocked(stage string) {
	now := time.Now()
	m.markControlReadyLocked(stage)
	m.coreReady = true
	if stage == "" {
		stage = "ready"
	}
	m.coreReadyStage = stage
	m.coreReadyLastErr = ""
	m.coreReadySince = now
}

func (m *Manager) markCoreNotReadyLocked(stage string, err error) {
	now := time.Now()
	m.coreReady = false
	if stage != "" {
		m.coreReadyStage = stage
	}
	if m.coreReadyStage == "" {
		m.coreReadyStage = "not_ready"
	}
	if err != nil {
		m.coreReadyLastErr = err.Error()
	}
	if m.coreReadySince.IsZero() || stage != "" {
		m.coreReadySince = now
	}
}

// WaitCoreReady 阻塞等待直到 QMI core 服务恢复就绪（coreReady == true）。
// 用于 modem reset 后的调用方门控，避免在 QMI 服务恢复窗口期内发起请求。
// 如果 core 已就绪，立即返回 nil。
func (m *Manager) WaitCoreReady(ctx context.Context) error {
	start := time.Now()
	m.mu.RLock()
	if m.coreReady {
		m.mu.RUnlock()
		return nil
	}
	m.mu.RUnlock()

	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			m.mu.RLock()
			stage := m.coreReadyStage
			lastErr := m.coreReadyLastErr
			since := m.coreReadySince
			m.mu.RUnlock()
			if stage == "" {
				stage = "unknown"
			}
			stageFor := time.Duration(0)
			if !since.IsZero() {
				stageFor = time.Since(since)
			}
			return fmt.Errorf(
				"等待 QMI core 收敛就绪超时 (waited=%s stage=%s stage_for=%s last_err=%s): %w",
				time.Since(start).Round(time.Millisecond),
				stage,
				stageFor.Round(time.Millisecond),
				strings.TrimSpace(lastErr),
				ctx.Err(),
			)
		case <-ticker.C:
			m.mu.RLock()
			ready := m.coreReady
			m.mu.RUnlock()
			if ready {
				return nil
			}
		}
	}
}

// WaitControlReady blocks until QMI client/services are initialized.
// It intentionally does not wait for SIM identity readability.
func (m *Manager) WaitControlReady(ctx context.Context) error {
	start := time.Now()
	m.mu.RLock()
	if m.controlReady {
		m.mu.RUnlock()
		return nil
	}
	m.mu.RUnlock()

	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			m.mu.RLock()
			stage := m.controlReadyStage
			since := m.controlReadySince
			m.mu.RUnlock()
			if stage == "" {
				stage = "unknown"
			}
			stageFor := time.Duration(0)
			if !since.IsZero() {
				stageFor = time.Since(since)
			}
			return fmt.Errorf(
				"等待 QMI control 就绪超时 (waited=%s stage=%s stage_for=%s): %w",
				time.Since(start).Round(time.Millisecond),
				stage,
				stageFor.Round(time.Millisecond),
				ctx.Err(),
			)
		case <-ticker.C:
			m.mu.RLock()
			ready := m.controlReady
			m.mu.RUnlock()
			if ready {
				return nil
			}
		}
	}
}

// WaitIdentityReady blocks until the full QMI core convergence gate passes.
// Today that convergence is represented by coreReady and includes identity readability.
func (m *Manager) WaitIdentityReady(ctx context.Context) error {
	if err := m.WaitCoreReady(ctx); err != nil {
		return fmt.Errorf("等待 QMI identity 收敛就绪失败: %w", err)
	}
	return nil
}

// IsConnected reports whether the data plane is currently connected.
func (m *Manager) IsConnected() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.state == StateConnected
}

// Settings returns the current IP settings / Settings 返回当前的 IP 设置
func (m *Manager) Settings() *qmi.RuntimeSettings {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return cloneRuntimeSettings(m.settings)
}

func (m *Manager) Stats() ManagerStats {
	if m == nil {
		return ManagerStats{}
	}
	return ManagerStats{
		StatusChecks:             m.statusChecks.Load(),
		DebouncedChecks:          m.debouncedChecks.Load(),
		ReconnectScheduled:       m.reconnectScheduled.Load(),
		StaleTimerIgnored:        m.staleTimerIgnored.Load(),
		ResetEvents:              m.resetEvents.Load(),
		ResetCoalesced:           m.resetCoalesced.Load(),
		RecoverAttempts:          m.recoverAttempts.Load(),
		RecoverSuccess:           m.recoverSuccess.Load(),
		RecoverBackoffMs:         m.recoverBackoffMs.Load(),
		ServiceTimeouts:          m.serviceTimeouts.Load(),
		ServiceTimeoutRecoveries: m.serviceTimeoutRecoveries.Load(),
	}
}

func (m *Manager) ClientStats() qmi.ClientStats {
	if m == nil {
		return qmi.ClientStats{}
	}
	m.mu.RLock()
	client := m.client
	m.mu.RUnlock()
	if client == nil {
		return qmi.ClientStats{}
	}
	return client.Stats()
}

func (m *Manager) emitEvent(event Event) {
	if m == nil || m.events == nil {
		return
	}
	m.events.Emit(event)
}

func (m *Manager) qmiIndicationEvent(eventType EventType, evt qmi.Event) Event {
	return Event{
		Type:       eventType,
		State:      m.State(),
		RawQMIType: evt.Type,
		ServiceID:  uint8(evt.ServiceID),
		MessageID:  evt.MessageID,
	}
}

func (m *Manager) emitQMIIndicationEvent(eventType EventType, evt qmi.Event) {
	m.emitEvent(m.qmiIndicationEvent(eventType, evt))
}

// emitSignalUpdate 更新信号快照并广播事件，返回是否真的采信了这份读数。
//
// 唯一的判断点：不携带测量结果的读数（射频刚恢复时 legacy API 返回的 -125 哨兵）
// 一律丢弃，绝不能进快照。快照的 RSSI 只由显式查询写入——NAS Event Report 指示当前
// 未被解析，而数据未连接时 doStatusCheck 会直接早退——所以一旦写进一个假值，
// 它可能长期没有任何机会被覆盖。
func (m *Manager) emitSignalUpdate(sig *qmi.SignalStrength) bool {
	if sig == nil {
		return false
	}
	if !sig.HasMeasurement() {
		m.log.WithField("rssi", sig.RSSI).
			Debug("Signal strength has no measurement yet, not caching")
		return false
	}
	// 原地更新快照，供上层零 IPC 读取信号强度
	m.snapshot.updateSignal(sig)
	m.emitEvent(Event{
		Type:   EventSignalUpdate,
		State:  m.State(),
		Signal: sig,
	})
	return true
}

func packetTLVMeta(packet *qmi.Packet) []qmi.TLVMeta {
	if packet == nil || len(packet.TLVs) == 0 {
		return nil
	}
	meta := make([]qmi.TLVMeta, 0, len(packet.TLVs))
	for _, tlv := range packet.TLVs {
		meta = append(meta, qmi.TLVMeta{
			Type:   tlv.Type,
			Length: len(tlv.Value),
		})
	}
	return meta
}

func isUnsupportedOptionalWMSIndicationError(err error) bool {
	if err == nil {
		return false
	}
	var qmiErr *qmi.QMIError
	if !errors.As(err, &qmiErr) || qmiErr == nil {
		return false
	}
	// QMIErrOpDeviceUnsupported (0x0034) 是 EC20 对 WMSGetTransportNetworkRegistrationStatus
	// (msg 0x004A) 的常见回应，含义等同于「设备不支持该操作」
	return qmiErr.ErrorCode == qmi.QMIErrInvalidQmiCmd ||
		qmiErr.ErrorCode == qmi.QMIErrNotSupported ||
		qmiErr.ErrorCode == qmi.QMIErrOpDeviceUnsupported
}

func (m *Manager) getSignalStrength(ctx context.Context) (*qmi.SignalStrength, error) {
	if m.querySignalStrength != nil {
		return m.querySignalStrength(ctx)
	}
	return withNASRecoveryValue(m, "getSignalStrength", func(nas *qmi.NASService) (*qmi.SignalStrength, error) {
		return nas.GetSignalStrength(ctx)
	})
}

func (m *Manager) getServingSystem(ctx context.Context) (*qmi.ServingSystem, error) {
	if m.queryServingSystem != nil {
		return m.queryServingSystem(ctx)
	}
	return withNASRecoveryValue(m, "getServingSystem", func(nas *qmi.NASService) (*qmi.ServingSystem, error) {
		return nas.GetServingSystem(ctx)
	})
}

func (m *Manager) getPacketServiceState(ctx context.Context) (qmi.ConnectionStatus, error) {
	if m.queryPacketServiceState != nil {
		return m.queryPacketServiceState(ctx)
	}
	// 查实际连着的那个族，见 packetStatusFamily。
	switch packetStatusFamily(m.handleV4, m.handleV6, m.wds != nil, m.wdsV6 != nil) {
	case familyV4:
		return m.wds.GetPacketServiceStatus(ctx)
	case familyV6:
		return m.wdsV6.GetPacketServiceStatus(ctx)
	default:
		return qmi.StatusUnknown, fmt.Errorf("wds service not available")
	}
}

func packetServiceStatusHasDataCall(status qmi.ConnectionStatus) bool {
	switch status {
	case qmi.StatusConnected, qmi.StatusSuspended, qmi.StatusAuthenticating:
		return true
	default:
		return false
	}
}

func (m *Manager) queryExistingPacketServiceStatus(ctx context.Context, wds *qmi.WDSService) (qmi.ConnectionStatus, error) {
	if m.queryExistingPacketServiceState != nil {
		return m.queryExistingPacketServiceState(ctx, wds)
	}
	if wds == nil {
		return qmi.StatusUnknown, fmt.Errorf("wds service not available")
	}
	return wds.GetPacketServiceStatus(ctx)
}

func (m *Manager) stopExistingPacketDataCall(ctx context.Context, wds *qmi.WDSService) error {
	if m.stopExistingDataCall != nil {
		return m.stopExistingDataCall(ctx, wds)
	}
	if wds == nil {
		return fmt.Errorf("wds service not available")
	}
	if err := wds.StopAnyNetworkInterface(ctx, true); err != nil {
		if isExistingDataStopNoopError(err) {
			return nil
		}
		return err
	}
	return nil
}

func isExistingDataStopNoopError(err error) bool {
	var qmiErr *qmi.QMIError
	if !errors.As(err, &qmiErr) || qmiErr == nil {
		return false
	}
	return qmiErr.ErrorCode == qmi.QMIErrOutOfCall || qmiErr.ErrorCode == qmi.QMIErrNoEffect
}

func (m *Manager) closeTemporaryWDSService(wds *qmi.WDSService) error {
	if m.closeWDSService != nil {
		return m.closeWDSService(wds)
	}
	if wds == nil {
		return nil
	}
	return wds.Close()
}

func (m *Manager) opContext(timeout time.Duration) (context.Context, context.CancelFunc) {
	base := context.Background()
	m.mu.RLock()
	if m.ctx != nil && m.ctx.Err() == nil {
		base = m.ctx
	}
	m.mu.RUnlock()

	if timeout <= 0 {
		return context.WithCancel(base)
	}
	return context.WithTimeout(base, timeout)
}

func maxDuration(a, b time.Duration) time.Duration {
	if a >= b {
		return a
	}
	return b
}

func (m *Manager) createWDSService(ctx context.Context) (*qmi.WDSService, error) {
	if m.newWDSService != nil {
		return m.newWDSService(ctx, m.client)
	}
	return qmi.NewWDSServiceWithContext(ctx, m.client)
}

func (m *Manager) createNASService(ctx context.Context) (*qmi.NASService, error) {
	if m.newNASService != nil {
		return m.newNASService(ctx, m.client)
	}
	return qmi.NewNASServiceWithContext(ctx, m.client)
}

func (m *Manager) createDMSService(ctx context.Context) (*qmi.DMSService, error) {
	if m.newDMSService != nil {
		return m.newDMSService(ctx, m.client)
	}
	return qmi.NewDMSServiceWithContext(ctx, m.client)
}

func (m *Manager) createUIMService(ctx context.Context) (*qmi.UIMService, error) {
	if m.newUIMService != nil {
		return m.newUIMService(ctx, m.client)
	}
	return qmi.NewUIMServiceWithContext(ctx, m.client)
}

func (m *Manager) createWDAService(ctx context.Context) (*qmi.WDAService, error) {
	if m.newWDAService != nil {
		return m.newWDAService(ctx, m.client)
	}
	return qmi.NewWDAServiceWithContext(ctx, m.client)
}

func (m *Manager) createWMSService(ctx context.Context) (*qmi.WMSService, error) {
	if m.newWMSService != nil {
		return m.newWMSService(ctx, m.client)
	}
	return qmi.NewWMSServiceWithContext(ctx, m.client)
}

func (m *Manager) createVOICEService(ctx context.Context) (*qmi.VOICEService, error) {
	if m.newVOICEService != nil {
		return m.newVOICEService(ctx, m.client)
	}
	return qmi.NewVOICEServiceWithContext(ctx, m.client)
}

func (m *Manager) createIMSService(ctx context.Context) (*qmi.IMSService, error) {
	if m.newIMSService != nil {
		return m.newIMSService(ctx, m.client)
	}
	return qmi.NewIMSServiceWithContext(ctx, m.client)
}

func (m *Manager) createIMSAService(ctx context.Context) (*qmi.IMSAService, error) {
	if m.newIMSAService != nil {
		return m.newIMSAService(ctx, m.client)
	}
	return qmi.NewIMSAServiceWithContext(ctx, m.client)
}

func (m *Manager) shouldAllocateWDA() bool {
	return strings.TrimSpace(m.cfg.Device.NetInterface) != "" && (m.cfg.EnableIPv4 || m.cfg.EnableIPv6)
}

func (m *Manager) shouldAllocateDataPlaneAtStart() bool {
	return m.cfg.DataPlanePolicy == DataPlanePolicyEager
}

func (m *Manager) dataPlaneDisabled() bool {
	return m.cfg.DataPlanePolicy == DataPlanePolicyDisabled
}

func (m *Manager) ensureDataPlaneServices(ctx context.Context) error {
	m.dataPlane.mu.Lock()
	defer m.dataPlane.mu.Unlock()
	return m.ensureDataPlaneServicesLocked(ctx)
}

// ensureDataPlaneServicesLocked allocates WDA/WDS and reconciles residual
// muxes. Callers must hold m.dataPlane.mu.
func (m *Manager) ensureDataPlaneServicesLocked(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if m.dataPlaneDisabled() {
		return ErrServiceNotReady("data-plane")
	}

	var err error
	if m.cfg.EnableIPv4 && m.wds == nil {
		if err := ctx.Err(); err != nil {
			return err
		}
		m.log.Debug("Allocating WDS client for IPv4...")
		m.wds, err = m.createWDSService(ctx)
		if err != nil {
			return fmt.Errorf("failed to allocate WDS client: %w", err)
		}
		m.log.Debug("Allocated WDS client for IPv4")
	}

	if m.cfg.EnableIPv6 && m.wdsV6 == nil {
		if err := ctx.Err(); err != nil {
			return err
		}
		m.log.Debug("Allocating WDS client for IPv6...")
		m.wdsV6, err = m.createWDSService(ctx)
		if err != nil {
			return fmt.Errorf("failed to allocate IPv6 WDS client: %w", err)
		}
		m.log.Debug("Allocated WDS client for IPv6")
	}

	if m.shouldAllocateWDA() && m.wda == nil {
		if err := ctx.Err(); err != nil {
			return err
		}
		m.log.Debug("Allocating WDA client...")
		m.wda, err = m.createWDAService(ctx)
		if err != nil {
			return fmt.Errorf("failed to allocate WDA client: %w", err)
		}
		m.log.Debug("Allocated WDA client")

		keepMuxIDs := m.activeMuxIDsLocked()
		// Clear any QMAP mux left allocated by a crashed previous process
		// before enableRawIP runs. New topologies keep the configured
		// physical-master name; discovery rejects an incompatible legacy
		// topology rather than silently mutating the wrong sysfs node.
		if deleted, err := netcfg.ReconcileResidualMux(m.cfg.Device.NetInterface, keepMuxIDs); err != nil {
			m.log.WithError(err).Warn("清理残留 QMAP mux 失败，继续初始化")
		} else if len(deleted) > 0 {
			m.log.Warnf("启动时清理了残留 QMAP mux: %v (上次进程异常退出的遗留状态)", deleted)
		}

		if err := m.enableRawIP(ctx); err != nil {
			if ctx.Err() != nil {
				return fmt.Errorf("failed to enable RawIP mode: %w", ctx.Err())
			}
			m.log.WithError(err).Warn("Failed to enable RawIP mode, falling back to 802.3")
		}
	} else if !m.shouldAllocateWDA() {
		m.log.Debug("Skipping WDA client allocation")
	}

	return nil
}

// EnsureDataPlaneTopology converges the declared default topology. New
// callers should use ConvergeDataPlane so they receive its stable snapshot.
func (m *Manager) EnsureDataPlaneTopology(ctx context.Context) error {
	_, err := m.ConvergeDataPlane(ctx, m.declaredDataPlaneSpec())
	return err
}

func contextWithMaxTimeout(ctx context.Context, limit time.Duration) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	if limit <= 0 {
		return context.WithCancel(ctx)
	}
	if deadline, ok := ctx.Deadline(); ok {
		remaining := time.Until(deadline)
		if remaining > 0 && remaining <= limit {
			return context.WithCancel(ctx)
		}
	}
	return context.WithTimeout(ctx, limit)
}

func copyWMSRouteConfig(cfg *qmi.WMSRouteConfig) *qmi.WMSRouteConfig {
	if cfg == nil {
		return nil
	}
	dup := &qmi.WMSRouteConfig{
		TransferStatusReportToClient: cfg.TransferStatusReportToClient,
		HasTransferStatusReport:      cfg.HasTransferStatusReport,
	}
	if len(cfg.Routes) > 0 {
		dup.Routes = append([]qmi.WMSRoute(nil), cfg.Routes...)
	}
	return dup
}

func isUsableWMSRouteConfig(cfg *qmi.WMSRouteConfig) bool {
	return cfg != nil && len(cfg.Routes) > 0
}

func boolPtr(v bool) *bool {
	out := v
	return &out
}

func (m *Manager) setWMSTransportState(status qmi.WMSTransportNetworkRegistration, known, unsupported bool) {
	m.mu.Lock()
	m.wmsTransportStatus = status
	m.wmsTransportKnown = known
	m.wmsTransportUnsupported = unsupported
	m.mu.Unlock()
}

func (m *Manager) setWMSTransportQueryError(err error) {
	m.mu.Lock()
	if err == nil {
		m.wmsTransportQueryError = ""
	} else {
		m.wmsTransportQueryError = err.Error()
	}
	m.mu.Unlock()
}

func (m *Manager) setWMSRoutesKnown(known bool) {
	m.mu.Lock()
	m.wmsRoutesKnown = known
	m.mu.Unlock()
}

func (m *Manager) cacheWMSRoutes(cfg *qmi.WMSRouteConfig) {
	m.mu.Lock()
	m.lastKnownGoodRoutes = copyWMSRouteConfig(cfg)
	m.wmsRoutesKnown = isUsableWMSRouteConfig(cfg)
	m.mu.Unlock()
}

func (m *Manager) setWMSLastNASRegistered(registered *bool) {
	m.mu.Lock()
	if registered == nil {
		m.wmsLastNASRegisteredKnown = false
		m.wmsLastNASRegistered = false
	} else {
		m.wmsLastNASRegisteredKnown = true
		m.wmsLastNASRegistered = *registered
	}
	m.mu.Unlock()
}

func (m *Manager) markWMSReadinessStale() {
	m.mu.Lock()
	m.wmsTransportStatus = 0
	m.wmsTransportKnown = false
	m.wmsTransportUnsupported = false
	m.wmsTransportQueryError = ""
	m.wmsLastTransportWarn = ""
	m.wmsLastTransportWarnAt = time.Time{}
	m.wmsLastNASRegisteredKnown = false
	m.wmsLastNASRegistered = false
	m.mu.Unlock()
}

func (m *Manager) cachedWMSRoutes() *qmi.WMSRouteConfig {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return copyWMSRouteConfig(m.lastKnownGoodRoutes)
}

func (m *Manager) wmsReadinessSnapshot() (status qmi.WMSTransportNetworkRegistration, known, unsupported, routesKnown bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.wmsTransportStatus, m.wmsTransportKnown, m.wmsTransportUnsupported, m.wmsRoutesKnown
}

func (m *Manager) wmsDiagnosticSnapshot() (status qmi.WMSTransportNetworkRegistration, known, unsupported bool, transportQueryError string, routesKnown bool, nasRegistered *bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if m.wmsLastNASRegisteredKnown {
		nasRegistered = boolPtr(m.wmsLastNASRegistered)
	}
	return m.wmsTransportStatus, m.wmsTransportKnown, m.wmsTransportUnsupported, m.wmsTransportQueryError, m.wmsRoutesKnown, nasRegistered
}

func (m *Manager) wmsTransportStatusString() string {
	status, known, unsupported, _, _, _ := m.wmsDiagnosticSnapshot()
	if unsupported {
		return "unsupported"
	}
	if !known {
		return "unknown"
	}
	return status.String()
}

func (m *Manager) shouldWarnTransportError(err error) bool {
	if err == nil {
		return false
	}

	now := time.Now()
	message := err.Error()

	m.mu.Lock()
	defer m.mu.Unlock()
	if message != "" && message == m.wmsLastTransportWarn && !m.wmsLastTransportWarnAt.IsZero() && now.Sub(m.wmsLastTransportWarnAt) < transportWarnCooldown {
		return false
	}
	m.wmsLastTransportWarn = message
	m.wmsLastTransportWarnAt = now
	return true
}

func (m *Manager) hasWMSReadyPath() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.wms != nil || m.registerWMSEventReport != nil || m.registerWMSIndications != nil || m.queryWMSTransportState != nil || m.queryWMSRoutes != nil
}

func (m *Manager) registerWMSEventReportWithContext(ctx context.Context) error {
	if m.registerWMSEventReport != nil {
		return m.registerWMSEventReport(ctx)
	}
	return m.withWMSRecovery("registerWMSEventReportWithContext", func(wms *qmi.WMSService) error {
		return wms.RegisterEventReport(ctx)
	})
}

func (m *Manager) registerWMSIndicationsWithContext(ctx context.Context, reportTransportNetworkRegistration bool) error {
	if m.registerWMSIndications != nil {
		return m.registerWMSIndications(ctx, reportTransportNetworkRegistration)
	}
	return m.withWMSRecovery("registerWMSIndicationsWithContext", func(wms *qmi.WMSService) error {
		return wms.IndicationRegister(ctx, reportTransportNetworkRegistration)
	})
}

func (m *Manager) registerNASIndicationsWithContext(ctx context.Context, cfg qmi.NASIndicationRegistration) error {
	if m.registerNASIndications != nil {
		return m.registerNASIndications(ctx, cfg)
	}
	return m.withNASRecovery("registerNASIndicationsWithContext", func(nas *qmi.NASService) error {
		return nas.RegisterIndicationsWithConfig(ctx, cfg)
	})
}

func (m *Manager) uimIndicationRegistrationMask() uint32 {
	return qmi.UIMEventRegistrationCardStatus |
		qmi.UIMEventRegistrationExtendedCardStatus |
		qmi.UIMEventRegistrationPhysicalSlotStatus
}

func (m *Manager) registerUIMIndicationsWithContext(ctx context.Context, uim *qmi.UIMService) (uint32, error) {
	if m.registerUIMIndications != nil {
		return m.registerUIMIndications(ctx)
	}
	if uim == nil {
		return 0, ErrServiceNotReady("UIM")
	}
	return uim.RegisterEvents(ctx, m.uimIndicationRegistrationMask())
}

func (m *Manager) registerVOICEIndicationsWithContext(ctx context.Context, cfg qmi.VoiceIndicationRegistration) error {
	if m.registerVOICEIndications != nil {
		return m.registerVOICEIndications(ctx, cfg)
	}
	return m.withVOICERecovery("registerVOICEIndicationsWithContext", func(voice *qmi.VOICEService) error {
		return voice.IndicationRegister(ctx, cfg)
	})
}

func (m *Manager) registerIMSAIndicationsWithContext(ctx context.Context, imsa *qmi.IMSAService, cfg qmi.IMSAIndicationRegistration) error {
	if m.registerIMSAIndications != nil {
		return m.registerIMSAIndications(ctx, cfg)
	}
	// 注入 hook 时 imsa 允许为 nil（测试就这么用），但真实路径上解引用 nil
	// 会 panic 在库里 —— 分配失败已改成"继续但不带这个服务"，nil 因此是常态。
	if imsa == nil {
		return ErrServiceNotReady("IMSA")
	}
	return imsa.RegisterIndications(ctx, cfg)
}

func (m *Manager) queryWMSTransportStateWithContext(ctx context.Context) (qmi.WMSTransportNetworkRegistration, error) {
	if m.queryWMSTransportState != nil {
		return m.queryWMSTransportState(ctx)
	}
	return m.WMSGetTransportNetworkRegistrationStatus(ctx)
}

func (m *Manager) queryWMSRoutesWithContext(ctx context.Context) (*qmi.WMSRouteConfig, error) {
	if m.queryWMSRoutes != nil {
		return m.queryWMSRoutes(ctx)
	}
	return m.WMSGetRoutes(ctx)
}

func (m *Manager) setWMSRoutesWithContext(ctx context.Context, routes []qmi.WMSRoute, transferStatusReportToClient bool) error {
	if m.setWMSRoutes != nil {
		return m.setWMSRoutes(ctx, routes, transferStatusReportToClient)
	}
	return m.WMSSetRoutes(ctx, routes, transferStatusReportToClient)
}

func (m *Manager) queryWMSSMSCWithContext(ctx context.Context) (string, error) {
	if m.queryWMSSMSC != nil {
		return m.queryWMSSMSC(ctx)
	}
	return m.WMSGetSMSCAddress(ctx)
}

func (m *Manager) queryNASRegisteredWithContext(ctx context.Context) (bool, error) {
	if m.queryNASRegistered != nil {
		return m.queryNASRegistered(ctx)
	}
	return withNASRecoveryValue(m, "queryNASRegisteredWithContext", func(nas *qmi.NASService) (bool, error) {
		return nas.IsRegistered(ctx)
	})
}

func (m *Manager) replayCachedWMSRoutes(ctx context.Context) {
	cfg := m.cachedWMSRoutes()
	if !isUsableWMSRouteConfig(cfg) {
		m.setWMSRoutesKnown(false)
		m.log.Debug("WMS routes unavailable and no cached routes to replay")
		return
	}

	if err := m.setWMSRoutesWithContext(ctx, cfg.Routes, cfg.TransferStatusReportToClient); err != nil {
		m.setWMSRoutesKnown(false)
		m.log.WithError(err).Warn("Failed to replay cached WMS routes")
		return
	}

	m.setWMSRoutesKnown(true)
	m.log.WithField("route_count", len(cfg.Routes)).Info("WMS routes replayed from cache")
}

func (m *Manager) refreshWMSRouteState(ctx context.Context, allowRouteReplay bool, quiet bool) {
	cfg, err := m.queryWMSRoutesWithContext(ctx)
	if err == nil && isUsableWMSRouteConfig(cfg) {
		m.cacheWMSRoutes(cfg)
		if !quiet {
			m.log.WithField("route_count", len(cfg.Routes)).Debug("WMS routes cached")
		}
		return
	}

	m.setWMSRoutesKnown(false)
	if err != nil {
		if !quiet {
			m.log.WithError(err).Warn("Failed to query WMS routes")
		}
	} else if !quiet {
		m.log.Debug("WMS routes unavailable or empty")
	}
	if allowRouteReplay {
		m.replayCachedWMSRoutes(ctx)
	}
}

func (m *Manager) refreshWMSTransportState(ctx context.Context, quiet bool) {
	status, err := m.queryWMSTransportStateWithContext(ctx)
	switch {
	case err == nil:
		m.setWMSTransportState(status, true, false)
		m.setWMSTransportQueryError(nil)
	case isUnsupportedOptionalWMSIndicationError(err):
		m.setWMSTransportState(0, false, true)
		m.setWMSTransportQueryError(err)
		if !quiet {
			m.log.WithError(err).Debug("WMS transport registration query not supported by modem")
		}
	default:
		m.setWMSTransportState(0, false, false)
		m.setWMSTransportQueryError(err)
		if !quiet {
			entry := m.log.WithError(err)
			if m.shouldWarnTransportError(err) {
				entry.Warn("Failed to query WMS transport registration status")
			} else {
				entry.Debug("Failed to query WMS transport registration status")
			}
		}
	}
}

func (m *Manager) logWMSRecoveryState(message string) {
	_, known, unsupported, transportQueryError, routesKnown, nasRegistered := m.wmsDiagnosticSnapshot()
	entry := m.log.
		WithField("transport_status", m.wmsTransportStatusString()).
		WithField("transport_known", known).
		WithField("transport_unsupported", unsupported).
		WithField("routes_known", routesKnown)
	if transportQueryError != "" {
		entry = entry.WithField("transport_query_error", transportQueryError)
	}
	if nasRegistered != nil {
		entry = entry.WithField("nas_registered", *nasRegistered)
	}
	entry.Debug(message)
}

func (m *Manager) refreshWMSState(ctx context.Context, opts wmsRefreshOptions) {
	if opts.includeRoutes {
		m.refreshWMSRouteState(ctx, opts.allowRouteReplay, opts.quiet)
	}
	if opts.includeTransport {
		m.refreshWMSTransportState(ctx, opts.quiet)
	}
	if opts.emitSummary {
		_, known, unsupported, routesKnown := m.wmsReadinessSnapshot()
		switch {
		case routesKnown && ((known && m.wmsTransportStatusString() == qmi.WMSTransportNetworkRegistrationFullService.String()) || unsupported):
			m.logWMSRecoveryState("WMS recovery state ready")
		default:
			m.logWMSRecoveryState("WMS recovery state degraded")
		}
	}
}

func (m *Manager) recoverWMSState() {
	m.recoverWMSStateWithContext(context.Background())
}

func (m *Manager) recoverWMSStateWithContext(parent context.Context) {
	if !m.hasWMSReadyPath() {
		return
	}

	if !m.cfg.DisableWMSInd {
		ctx, cancel := contextWithMaxTimeout(parent, m.cfg.Timeouts.IndicationRegister)
		if err := m.registerWMSEventReportWithContext(ctx); err != nil {
			m.log.WithError(err).Warn("Failed to register SMS indications")
		}
		cancel()

		ctx, cancel = contextWithMaxTimeout(parent, m.cfg.Timeouts.IndicationRegister)
		if err := m.registerWMSIndicationsWithContext(ctx, true); err != nil {
			if isUnsupportedOptionalWMSIndicationError(err) {
				m.log.WithError(err).Debug("WMS transport registration indications not supported by modem")
			} else {
				m.log.WithError(err).Warn("Failed to register WMS transport registration indications")
			}
		}
		cancel()
	} else {
		m.log.Debug("WMS indications disabled by config")
	}

	ctx, cancel := contextWithMaxTimeout(parent, maxDuration(m.cfg.Timeouts.IndicationRegister, m.cfg.Timeouts.StatusCheck))
	defer cancel()
	m.refreshWMSState(ctx, wmsRefreshOptions{
		includeRoutes:    true,
		includeTransport: true,
		allowRouteReplay: true,
		emitSummary:      true,
		reason:           "recover",
	})
}

func (m *Manager) maybeRefreshWMSReadiness(reason string) {
	if !m.hasWMSReadyPath() {
		return
	}

	m.mu.Lock()
	if m.wmsReadinessRefreshPending {
		m.mu.Unlock()
		return
	}
	m.wmsReadinessRefreshPending = true
	m.mu.Unlock()

	go func() {
		defer func() {
			m.mu.Lock()
			m.wmsReadinessRefreshPending = false
			m.mu.Unlock()
		}()

		ctx, cancel := m.opContext(m.cfg.Timeouts.StatusCheck)
		defer cancel()
		m.refreshWMSState(ctx, wmsRefreshOptions{
			includeRoutes:    true,
			includeTransport: true,
			allowRouteReplay: false,
			emitSummary:      true,
			reason:           reason,
		})
		m.log.WithField("reason", reason).Debug("WMS readiness refresh completed")
	}()
}

func (m *Manager) smsReadyWithContext(ctx context.Context) (bool, bool, error) {
	if !m.hasWMSReadyPath() {
		return false, false, ErrServiceNotReady("WMS")
	}

	m.refreshWMSState(ctx, wmsRefreshOptions{
		includeRoutes:    true,
		includeTransport: true,
		allowRouteReplay: false,
		emitSummary:      false,
		quiet:            true,
		reason:           "sms-ready-check",
	})

	status, known, unsupported, routesKnown := m.wmsReadinessSnapshot()
	transportStatus := m.wmsTransportStatusString()
	if known && transportStatus == qmi.WMSTransportNetworkRegistrationFullService.String() {
		m.setWMSLastNASRegistered(nil)
		return true, false, nil
	}
	if known {
		switch status {
		case qmi.WMSTransportNetworkRegistrationNoService,
			qmi.WMSTransportNetworkRegistrationInProcess,
			qmi.WMSTransportNetworkRegistrationFailure,
			qmi.WMSTransportNetworkRegistrationLimitedService:
			m.setWMSLastNASRegistered(nil)
			return false, false, nil
		}
	}
	if unsupported || transportStatus == "unknown" {
		if !routesKnown {
			m.setWMSLastNASRegistered(nil)
			return false, false, nil
		}
		registered, err := m.queryNASRegisteredWithContext(ctx)
		if err != nil {
			m.setWMSLastNASRegistered(nil)
			return false, false, err
		}
		m.setWMSLastNASRegistered(boolPtr(registered))
		return registered, true, nil
	}
	m.setWMSLastNASRegistered(nil)
	return false, false, nil
}

// EnsureSMSReady performs a minimal compatibility check for SMS sending.
func (m *Manager) EnsureSMSReady(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if !m.hasWMSReadyPath() {
		return ErrServiceNotReady("WMS")
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	return nil
}

func (m *Manager) currentSMSReadinessDetails() SMSNotReadyError {
	status, known, unsupported, transportQueryError, routesKnown, nasRegistered := m.wmsDiagnosticSnapshot()
	transportStatus := "unknown"
	switch {
	case unsupported:
		transportStatus = "unsupported"
	case known:
		transportStatus = status.String()
	}
	return SMSNotReadyError{
		TransportStatus:      transportStatus,
		TransportKnown:       known,
		TransportUnsupported: unsupported,
		TransportQueryError:  transportQueryError,
		RoutesKnown:          routesKnown,
		NASRegistered:        nasRegistered,
	}
}

func (m *Manager) currentSMSNotReadyError() *SMSNotReadyError {
	details := m.currentSMSReadinessDetails()
	return &details
}

func (m *Manager) scheduleAfter(delay time.Duration, fn func()) {
	wrapped := func() {
		m.mu.RLock()
		ctx := m.ctx
		m.mu.RUnlock()
		if ctx != nil && ctx.Err() != nil {
			m.staleTimerIgnored.Add(1)
			return
		}
		fn()
	}
	if m.afterFunc != nil {
		m.afterFunc(delay, wrapped)
		return
	}
	var timer *time.Timer
	timer = time.AfterFunc(delay, func() {
		m.timerMu.Lock()
		if timer != nil {
			delete(m.scheduledTimers, timer)
		}
		m.timerMu.Unlock()
		wrapped()
	})

	m.timerMu.Lock()
	if m.scheduledTimers == nil {
		m.scheduledTimers = make(map[*time.Timer]struct{})
	}
	m.scheduledTimers[timer] = struct{}{}
	m.timerMu.Unlock()
}

func (m *Manager) stopScheduledTimers() {
	m.timerMu.Lock()
	defer m.timerMu.Unlock()
	for timer := range m.scheduledTimers {
		timer.Stop()
		delete(m.scheduledTimers, timer)
	}
	m.targetedCheckScheduled = false
	m.postRegRefreshScheduled = false
}

func (m *Manager) scheduleTargetedCheck() {
	m.timerMu.Lock()
	if m.targetedCheckScheduled {
		m.timerMu.Unlock()
		m.debouncedChecks.Add(1)
		return
	}
	m.targetedCheckScheduled = true
	m.timerMu.Unlock()

	m.scheduleAfter(m.cfg.HealthPolicy.IndicationDebounce, func() {
		m.timerMu.Lock()
		m.targetedCheckScheduled = false
		m.timerMu.Unlock()

		if accepted, coalesced := m.enqueueEvent(eventCheckTargeted); !accepted || coalesced {
			m.debouncedChecks.Add(1)
		}
	})
}

func isRegisteredOrRoaming(state qmi.RegistrationState) bool {
	return state == qmi.RegStateRegistered || state == qmi.RegStateRoaming
}

func (m *Manager) maybeSchedulePostRegRefresh(prev, curr *qmi.ServingSystem, reason string) {
	if m == nil || curr == nil {
		return
	}
	if !isRegisteredOrRoaming(curr.RegistrationState) {
		return
	}

	// 当注册状态从未注册/搜索切到已注册时优先触发；
	// 即使已是注册态，只要长时间未补拉也允许周期性兜底。
	transitionToReady := prev == nil || !isRegisteredOrRoaming(prev.RegistrationState)

	now := time.Now()
	m.timerMu.Lock()
	if m.postRegRefreshScheduled {
		m.timerMu.Unlock()
		return
	}
	if !transitionToReady && !m.postRegRefreshLastAt.IsZero() && now.Sub(m.postRegRefreshLastAt) < defaultPostRegRefreshCooldown {
		m.timerMu.Unlock()
		return
	}
	m.postRegRefreshScheduled = true
	m.timerMu.Unlock()

	m.scheduleAfter(defaultPostRegRefreshDelay, func() {
		m.timerMu.Lock()
		m.postRegRefreshScheduled = false
		m.postRegRefreshLastAt = time.Now()
		m.timerMu.Unlock()
		m.doPostRegistrationRefresh(reason)
	})
}

func (m *Manager) doPostRegistrationRefresh(reason string) {
	if m == nil {
		return
	}

	m.mu.RLock()
	coreReady := m.coreReady
	stopping := m.state == StateStopping
	m.mu.RUnlock()
	if !coreReady || stopping {
		return
	}

	start := time.Now()
	ctx, cancel := m.opContext(defaultPostRegRefreshTimeout)
	defer cancel()

	var (
		servingUpdated bool
		signalUpdated  bool
		rssiUpdated    bool
	)

	if ss, err := m.getServingSystem(ctx); err != nil {
		m.log.WithError(err).Debug("Post-reg refresh: failed to query serving system")
	} else if ss != nil {
		servingUpdated = true
		m.snapshot.updateServingFromQuery(ss)
		m.emitEvent(Event{
			Type:          EventServingSystemChanged,
			State:         m.State(),
			ServingSystem: ss,
		})
	}

	if info, err := m.GetSignalInfo(ctx); err != nil {
		m.log.WithError(err).Debug("Post-reg refresh: failed to query NAS signal info")
	} else if info != nil {
		signalUpdated = true
		m.snapshot.updateNASSignalInfo(info)
		m.emitEvent(Event{
			Type:          EventNASSignalInfoChanged,
			State:         m.State(),
			NASSignalInfo: info,
		})
	}

	// 本次刷新在驻网跃迁后 defaultPostRegRefreshDelay(800ms) 就触发，射频若刚从 RFOff
	// 恢复，模组往往还没做完测量；emitSignalUpdate 会把这种读数挡掉并返回 false。
	if sig, err := m.getSignalStrength(ctx); err != nil {
		m.log.WithError(err).Debug("Post-reg refresh: failed to query signal strength")
	} else {
		rssiUpdated = m.emitSignalUpdate(sig)
	}

	m.log.WithField("reason", reason).
		WithField("serving_updated", servingUpdated).
		WithField("signal_info_updated", signalUpdated).
		WithField("signal_strength_updated", rssiUpdated).
		WithField("elapsed_ms", time.Since(start).Milliseconds()).
		Debug("Post-reg refresh completed")
}

// OpenLogicalChannel opens a UIM logical channel using the manager stop timeout.
func (m *Manager) OpenLogicalChannel(slot uint8, aid []byte) (byte, error) {
	ctx, cancel := m.opContext(m.cfg.Timeouts.Stop)
	defer cancel()
	return m.OpenLogicalChannelContext(ctx, slot, aid)
}

// OpenLogicalChannelContext opens a UIM logical channel using the caller context.
func (m *Manager) OpenLogicalChannelContext(ctx context.Context, slot uint8, aid []byte) (byte, error) {
	return withCardAccessValue(m, ctx, func() (byte, error) {
		return m.openLogicalChannelContextUngated(ctx, slot, aid)
	})
}

func (m *Manager) openLogicalChannelContextUngated(ctx context.Context, slot uint8, aid []byte) (byte, error) {
	if m.openLogicalChannelHook != nil {
		return m.openLogicalChannelHook(ctx, slot, aid)
	}
	return withUIMRecoveryValue(m, "OpenLogicalChannel", func(uim *qmi.UIMService) (byte, error) {
		return uim.OpenLogicalChannel(ctx, slot, aid)
	})
}

// CloseLogicalChannel closes a UIM logical channel using the manager stop timeout.
func (m *Manager) CloseLogicalChannel(slot uint8, channel uint8) error {
	ctx, cancel := m.opContext(m.cfg.Timeouts.Stop)
	defer cancel()
	return m.CloseLogicalChannelContext(ctx, slot, channel)
}

// CloseLogicalChannelContext closes a UIM logical channel using the caller context.
func (m *Manager) CloseLogicalChannelContext(ctx context.Context, slot uint8, channel uint8) error {
	_, err := withCardAccessValue(m, ctx, func() (struct{}, error) {
		return struct{}{}, m.closeLogicalChannelContextUngated(ctx, slot, channel)
	})
	return err
}

func (m *Manager) closeLogicalChannelContextUngated(ctx context.Context, slot uint8, channel uint8) error {
	if m.closeLogicalChannelHook != nil {
		return m.closeLogicalChannelHook(ctx, slot, channel)
	}
	return m.withUIMRecovery("CloseLogicalChannel", func(uim *qmi.UIMService) error {
		return uim.CloseLogicalChannel(ctx, slot, channel)
	})
}

// SendAPDU transmits a raw APDU using the manager stop timeout.
func (m *Manager) SendAPDU(slot uint8, channel uint8, command []byte) ([]byte, error) {
	ctx, cancel := m.opContext(m.cfg.Timeouts.Stop)
	defer cancel()
	return m.SendAPDUContext(ctx, slot, channel, command)
}

// SendAPDUContext transmits a raw APDU using the caller context.
func (m *Manager) SendAPDUContext(ctx context.Context, slot uint8, channel uint8, command []byte) ([]byte, error) {
	return withCardAccessValue(m, ctx, func() ([]byte, error) {
		return m.sendAPDUContextUngated(ctx, slot, channel, command)
	})
}

func (m *Manager) sendAPDUContextUngated(ctx context.Context, slot uint8, channel uint8, command []byte) ([]byte, error) {
	if m.sendAPDUHook != nil {
		return m.sendAPDUHook(ctx, slot, channel, command)
	}
	return withUIMRecoveryValue(m, "SendAPDU", func(uim *qmi.UIMService) ([]byte, error) {
		return uim.SendAPDU(ctx, slot, channel, command)
	})
}

// UIMAuthenticateContext runs a QMI UIM Authenticate on the given session using the
// caller context, without opening a logical channel. data and the returned result are
// secrets and must not be logged.
func (m *Manager) UIMAuthenticateContext(ctx context.Context, sessionType uint8, aid []byte, authContext uint8, data []byte) (*qmi.UIMAuthenticateResult, error) {
	return withCardAccessValue(m, ctx, func() (*qmi.UIMAuthenticateResult, error) {
		return m.uimAuthenticateContextUngated(ctx, sessionType, aid, authContext, data)
	})
}

func (m *Manager) uimAuthenticateContextUngated(ctx context.Context, sessionType uint8, aid []byte, authContext uint8, data []byte) (*qmi.UIMAuthenticateResult, error) {
	if m.uimAuthenticateHook != nil {
		return m.uimAuthenticateHook(ctx, sessionType, aid, authContext, data)
	}
	return withUIMRecoveryValue(m, "UIMAuthenticate", uimAuthenticateResendGuard(func(uim *qmi.UIMService) (*qmi.UIMAuthenticateResult, error) {
		return uim.Authenticate(ctx, sessionType, aid, authContext, data)
	}))
}

// uimAuthenticateResendGuard stops withUIMRecoveryValue's rebind retry from resending
// an Authenticate that may already have reached the card. Running the same RAND/AUTN
// twice consumes the card's sequence number, so only failures that prove the request
// never got there (client/service not ready) may be resent; after a timeout or a
// card-reported status word the first error is returned again.
func uimAuthenticateResendGuard(fn func(uim *qmi.UIMService) (*qmi.UIMAuthenticateResult, error)) func(uim *qmi.UIMService) (*qmi.UIMAuthenticateResult, error) {
	var final error
	return func(uim *qmi.UIMService) (*qmi.UIMAuthenticateResult, error) {
		if final != nil {
			return nil, final
		}
		result, err := fn(uim)
		var cardErr *qmi.UIMCardError
		if isServiceTimeoutError(err) || errors.As(err, &cardErr) {
			final = err
		}
		return result, err
	}
}

// GetNativeMCCMNC 获取原生归属地 MCC 和 MNC
func (m *Manager) GetNativeSPN(ctx context.Context) (string, error) {
	return withCardAccessValue(m, ctx, func() (string, error) {
		return withUIMRecoveryValue(m, "GetNativeSPN", func(uim *qmi.UIMService) (string, error) {
			return uim.GetNativeSPN(ctx)
		})
	})
}

func (m *Manager) GetSIMMetadata(ctx context.Context) (*qmi.SIMMetadata, error) {
	return withCardAccessValue(m, ctx, func() (*qmi.SIMMetadata, error) {
		return withUIMRecoveryValue(m, "GetSIMMetadata", func(uim *qmi.UIMService) (*qmi.SIMMetadata, error) {
			return uim.GetSIMMetadata(ctx)
		})
	})
}

func (m *Manager) GetUSIMAID(ctx context.Context) ([]byte, error) {
	return withCardAccessValue(m, ctx, func() ([]byte, error) {
		return withUIMRecoveryValue(m, "GetUSIMAID", func(uim *qmi.UIMService) ([]byte, error) {
			return uim.GetUSIMAID(ctx)
		})
	})
}

// ListUIMApplications returns the complete application list from UIM card
// status, including each application's state and full AID.
func (m *Manager) ListUIMApplications(ctx context.Context) ([]qmi.UIMApplication, error) {
	return withCardAccessValue(m, ctx, func() ([]qmi.UIMApplication, error) {
		return withUIMRecoveryValue(m, "ListUIMApplications", func(uim *qmi.UIMService) ([]qmi.UIMApplication, error) {
			return uim.ListApplications(ctx)
		})
	})
}

func (m *Manager) GetISIMAID(ctx context.Context) ([]byte, error) {
	return withCardAccessValue(m, ctx, func() ([]byte, error) {
		return withUIMRecoveryValue(m, "GetISIMAID", func(uim *qmi.UIMService) ([]byte, error) {
			return uim.GetISIMAID(ctx)
		})
	})
}

func (m *Manager) GetHomePLMN(ctx context.Context) (mcc, mnc string, err error) {
	type nativeLocation struct {
		mcc string
		mnc string
	}
	location, err := withCardAccessValue(m, ctx, func() (nativeLocation, error) {
		return withUIMRecoveryValue(m, "GetHomePLMN", func(uim *qmi.UIMService) (nativeLocation, error) {
			localMCC, localMNC, callErr := uim.GetHomePLMN(ctx)
			return nativeLocation{
				mcc: localMCC,
				mnc: localMNC,
			}, callErr
		})
	})
	if err != nil {
		return "", "", err
	}
	return location.mcc, location.mnc, nil
}

// GetNativeMCCMNC is retained for callers using the older name. Its
// semantics are the strict SIM home PLMN semantics of GetHomePLMN.
func (m *Manager) GetNativeMCCMNC(ctx context.Context) (mcc, mnc string, err error) {
	return m.GetHomePLMN(ctx)
}

// GetServingPLMN returns the exact serving PLMN from the BCD-coded Cell
// Location information. NAS ServingSystem's numeric MNC is intentionally not
// used because it cannot preserve the two- versus three-digit distinction.
func (m *Manager) GetServingPLMN(ctx context.Context) (mcc, mnc string, err error) {
	serving, err := m.GetServingSystem(ctx)
	if err != nil {
		return "", "", err
	}
	if serving == nil {
		return "", "", fmt.Errorf("serving_plmn_unavailable: serving system is nil")
	}
	cell, err := m.NASGetCellLocationInfo(ctx)
	if err != nil {
		return "", "", fmt.Errorf("serving_plmn_unavailable: cell location: %w", err)
	}
	return qmi.ServingPLMNFromCellLocation(cell, serving.RadioInterface)
}

// RotateIP disconnects and reconnects to get a new IP address / RotateIP 断开并重新连接以获取新 IP 地址
func (m *Manager) RotateIP() (resultErr error) {
	m.dataOpMu.Lock()
	defer m.dataOpMu.Unlock()
	defer func() { m.cleanupFailedDefaultDataCall(resultErr) }()
	verifyCtx, verifyCancel := m.opContext(5 * time.Second)
	verifyErr := m.verifyDefaultDataCurrent(verifyCtx)
	verifyCancel()
	if verifyErr != nil {
		return verifyErr
	}

	m.mu.Lock()
	if m.state != StateConnected {
		m.mu.Unlock()
		return fmt.Errorf("not connected, cannot rotate IP")
	}
	m.isRotating = true // Suppress status checks / 抑制状态检查
	m.mu.Unlock()

	defer func() {
		m.mu.Lock()
		m.isRotating = false
		m.mu.Unlock()
	}()

	oldIP := ""
	if m.settings != nil && m.settings.IPv4Address != nil {
		oldIP = m.settings.IPv4Address.String()
	}
	m.log.Infof("Rotating IP (current: %s)...", oldIP)

	ctx, cancel := m.opContext(m.cfg.Timeouts.Dial)
	defer cancel()

	// 1. Disconnect data call(s) / 1. 断开数据呼叫
	if m.handleV4 != 0 && m.wds != nil {
		_ = m.wds.StopNetworkInterface(ctx, m.handleV4)
		m.handleV4 = 0
	}
	if m.handleV6 != 0 && m.wdsV6 != nil {
		_ = m.wdsV6.StopNetworkInterface(ctx, m.handleV6)
		m.handleV6 = 0
	}

	// Flush old addresses to avoid duplicates / 清除旧地址以避免重复
	m.flushDefaultDataAddresses()

	// 3. Reconnect / 3. 重新连接
	handle, err := m.startDefaultDataCall(ctx, m.wds, qmi.IpFamilyV4)
	if err != nil {
		return m.rotateViaRadioReset()
	}

	// CHECK BEFORE CONFIG: Quickly check if IP actually changed / 配置前检查: 快速检查 IP 是否真的变了
	settings, err := m.wds.GetRuntimeSettings(ctx, qmi.IpFamilyV4)
	if err == nil && settings.IPv4Address != nil && settings.IPv4Address.String() == oldIP {
		m.log.Warn("IP same after redial, forcing radio reset...")
		m.wds.StopNetworkInterface(ctx, handle)
		return m.rotateViaRadioReset()
	}
	m.handleV4 = handle

	// Redial IPv6 alongside IPv4 so the v6 bearer isn't left permanently down / 与 IPv4 一起重拨 IPv6，避免 v6 承载永久丢失
	m.redialIPv6(ctx)
	if err := m.verifyDefaultDataCurrent(ctx); err != nil {
		return err
	}

	// 4. Reconfigure network / 4. 重新配置网络
	if err := m.configureNetwork(); err != nil {
		return err
	}
	if err := m.verifyDefaultDataCurrent(ctx); err != nil {
		return err
	}

	// Restore connected state / 恢复已连接状态
	m.setState(StateConnected)
	m.retryCount = 0

	newIP := ""
	if m.settings != nil && m.settings.IPv4Address != nil {
		newIP = m.settings.IPv4Address.String()
	}

	if oldIP == newIP {
		m.log.Warn("IP unchanged, trying radio reset...")
		return m.rotateViaRadioReset()
	}

	m.log.Infof("IP rotated: %s -> %s", oldIP, newIP)

	// Emit IP change event / 5. 发送 IP 变化事件
	m.emitEvent(Event{
		Type:     EventIPChanged,
		State:    StateConnected,
		Settings: m.settings,
	})

	return nil
}

// rotateViaRadioReset performs IP rotation by resetting the radio / rotateViaRadioReset 通过重置射频执行 IP 轮换
func (m *Manager) rotateViaRadioReset() (resultErr error) {
	defer func() { m.cleanupFailedDefaultDataCall(resultErr) }()
	verifyCtx, verifyCancel := m.opContext(5 * time.Second)
	verifyErr := m.verifyDefaultDataCurrent(verifyCtx)
	verifyCancel()
	if verifyErr != nil {
		return verifyErr
	}
	// A radio power cycle is device-wide: it destroys any secondary PDN
	// riding the same radio (the VoLTE IMS bearer). This is a separate
	// implementation from RadioReset(), so guarding that one is not enough --
	// "redial produced the same IP" is the normal escalation for rotation, so
	// this path is reached by ordinary user action.
	if m.hasActiveManagedPDN() {
		m.log.Warn("IP 轮换需要射频复位，但存在活跃的次级 PDN(如 VoLTE IMS 承载)，拒绝复位")
		return ErrRotateBlockedBySecondaryPDN
	}

	ctx, cancel := m.opContext(m.cfg.Timeouts.Dial)
	defer cancel()

	oldIP := ""
	if m.settings != nil && m.settings.IPv4Address != nil {
		oldIP = m.settings.IPv4Address.String()
	}

	// 1. Disconnect current call(s) / 1. 断开当前呼叫
	if m.handleV4 != 0 && m.wds != nil {
		m.wds.StopNetworkInterface(ctx, m.handleV4)
		m.handleV4 = 0
	}
	if m.handleV6 != 0 && m.wdsV6 != nil {
		m.wdsV6.StopNetworkInterface(ctx, m.handleV6)
		m.handleV6 = 0
	}

	// Flush old addresses / 2. 清除旧地址
	m.flushDefaultDataAddresses()

	// 2. Radio off / 3. 关闭射频
	if err := m.withDMSRecovery("rotateViaRadioReset.RadioPowerCycle", func(dms *qmi.DMSService) error {
		m.log.Info("Turning radio off...")
		if powerErr := dms.RadioPower(ctx, false); powerErr != nil {
			return powerErr
		}
		// 3. Radio on / 4. 打开射频
		m.log.Info("Turning radio on...")
		if powerErr := dms.RadioPower(ctx, true); powerErr != nil {
			return powerErr
		}
		// No fixed sleep here, start polling immediately / 此处无固定睡眠，立即开始轮询
		return nil
	}); err != nil {
		m.log.WithError(err).Warn("Radio power cycle failed during rotateViaRadioReset")
	}

	// 4. Wait for registration / 5. 等待注册
	m.mu.Lock()
	m.regNotify = make(chan bool, 1)
	notify := m.regNotify
	m.mu.Unlock()

	defer func() {
		m.mu.Lock()
		m.regNotify = nil
		m.mu.Unlock()
	}()

	// Initial check in case we already registered / 初始检查，以防我们已经注册了
	if registered, _ := withNASRecoveryValue(m, "rotateViaRadioReset.IsRegistered", func(nas *qmi.NASService) (bool, error) {
		return nas.IsRegistered(ctx)
	}); registered {
		goto registered
	}

	m.log.Info("Waiting for network registration (via indication)...")
	select {
	case <-notify:
		m.log.Debug("Received registration indication")
	case <-time.After(10 * time.Second):
		m.log.Warn("Registration timeout, trying to connect anyway")
	case <-ctx.Done():
		return ctx.Err()
	}

registered:

	// 5. Reconnect / 6. 重新连接
	handle, err := m.startDefaultDataCall(ctx, m.wds, qmi.IpFamilyV4)
	if err != nil {
		return fmt.Errorf("redial after radio reset failed: %w", err)
	}
	m.handleV4 = handle

	// Redial IPv6 alongside IPv4 so the v6 bearer isn't left permanently down / 与 IPv4 一起重拨 IPv6，避免 v6 承载永久丢失
	m.redialIPv6(ctx)
	if err := m.verifyDefaultDataCurrent(ctx); err != nil {
		return err
	}

	// 6. Reconfigure network / 7. 重新配置网络
	if err := m.configureNetwork(); err != nil {
		return err
	}
	if err := m.verifyDefaultDataCurrent(ctx); err != nil {
		return err
	}

	// Restore connected state / 恢复已连接状态
	m.setState(StateConnected)
	m.retryCount = 0

	newIP := ""
	if m.settings != nil && m.settings.IPv4Address != nil {
		newIP = m.settings.IPv4Address.String()
	}

	m.log.Infof("IP rotated via radio reset: %s -> %s", oldIP, newIP)

	// Emit IP change event / 8. 发送 IP 变化事件
	m.emitEvent(Event{
		Type:     EventIPChanged,
		State:    StateConnected,
		Settings: m.settings,
	})

	return nil
}

// redialIPv6 stops any stale IPv6 handle and starts a fresh IPv6 data call.
// It is best-effort: failures are logged but don't fail the caller, matching
// the existing "IPv4 is primary, IPv6 continues on a best-effort basis" behavior in doConnect.
// redialIPv6 停止陈旧的 IPv6 handle 并重新拨号 IPv6，失败时仅记录日志，不影响调用方（与 doConnect 中 IPv4 为主、IPv6 尽力而为的行为一致）
func (m *Manager) redialIPv6(ctx context.Context) {
	if err := m.verifyDefaultDataCurrent(ctx); err != nil {
		m.log.Warn("默认数据租约失效，取消IPv6重拨")
		return
	}
	if !m.cfg.EnableIPv6 || m.wdsV6 == nil {
		return
	}
	if m.handleV6 != 0 {
		_ = m.wdsV6.StopNetworkInterface(ctx, m.handleV6)
		m.handleV6 = 0
	}
	handle, err := m.startDefaultDataCall(ctx, m.wdsV6, qmi.IpFamilyV6)
	if err != nil {
		m.log.WithError(err).Warn("IPv6 redial failed during IP rotation")
		return
	}
	m.handleV6 = handle
	m.log.Infof("IPv6 redialed, handle=0x%08x", handle)
}

// ============================================================================
// Internal methods / 内部方法
// ============================================================================

func (m *Manager) setState(s State) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.state != s {
		m.log.Infof("State: %s -> %s", m.state, s)
		m.state = s
	}
}

type startupServiceTask struct {
	run func(context.Context) error
}

func (m *Manager) runStartupServiceTasks(ctx context.Context, fatal bool, tasks []startupServiceTask) error {
	if ctx == nil {
		ctx = context.Background()
	}

	taskCtx := ctx
	cancel := func() {}
	if fatal {
		taskCtx, cancel = context.WithCancel(ctx)
		defer cancel()
	}

	var wg sync.WaitGroup
	var mu sync.Mutex
	var firstErr error

	recordErr := func(err error) {
		if err == nil {
			return
		}
		mu.Lock()
		if firstErr == nil {
			firstErr = err
			if fatal {
				cancel()
			}
		}
		mu.Unlock()
	}

	wg.Add(len(tasks))
	for _, task := range tasks {
		task := task
		go func() {
			defer wg.Done()
			if err := taskCtx.Err(); err != nil {
				recordErr(err)
				return
			}
			if err := task.run(taskCtx); err != nil {
				recordErr(err)
			}
		}()
	}
	wg.Wait()
	if fatal {
		return firstErr
	}
	return nil
}

// hasQMIService 检查底层 Client 是否声明支持该服务。
// 仅在 client 初始化完成后调用有效。
func (m *Manager) hasQMIService(service uint16) bool {
	m.mu.RLock()
	client := m.client
	m.mu.RUnlock()
	if client == nil {
		return false
	}
	return client.HasService(service)
}

func (m *Manager) allocateServices(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	if m.shouldAllocateDataPlaneAtStart() {
		if err := m.ensureDataPlaneServices(ctx); err != nil {
			return err
		}
	} else {
		m.log.Debug("Skipping data-plane service allocation at startup")
	}

	coreTasks := []startupServiceTask{
		{
			run: func(taskCtx context.Context) error {
				m.log.Debug("Allocating NAS client...")
				nas, err := m.createNASService(taskCtx)
				if err != nil {
					m.log.WithError(err).Warn("Failed to allocate NAS client")
					return fmt.Errorf("failed to allocate NAS client: %w", err)
				}
				m.log.Debug("Allocated NAS client")
				m.mu.Lock()
				m.nas = nas
				m.mu.Unlock()

				indCtx, cancel := contextWithMaxTimeout(taskCtx, m.cfg.Timeouts.IndicationRegister)
				defer cancel()
				if err := m.registerNASIndicationsWithContext(indCtx, qmi.NASIndicationRegistration{
					ServingSystemChanged:        true,
					SystemInfo:                  true,
					NetworkTime:                 true,
					SignalInfo:                  true,
					OperatorName:                true,
					NetworkReject:               true,
					IncrementalNetworkScan:      true,
					EventReportSignalThresholds: []int8{-60, -85},
				}); err != nil {
					m.log.WithError(err).Warn("Failed to register NAS indications")
					return fmt.Errorf("failed to register NAS indications: %w", err)
				}
				return nil
			},
		},
		{
			run: func(taskCtx context.Context) error {
				m.log.Debug("Allocating DMS client...")
				dms, err := m.createDMSService(taskCtx)
				if err != nil {
					m.log.WithError(err).Warn("Failed to allocate DMS client")
					return fmt.Errorf("failed to allocate DMS client: %w", err)
				}
				m.log.Debug("Allocated DMS client")
				m.mu.Lock()
				m.dms = dms
				m.mu.Unlock()
				return nil
			},
		},
		{
			run: func(taskCtx context.Context) error {
				m.log.Debug("Allocating UIM client...")
				uim, err := m.createUIMService(taskCtx)
				if err != nil {
					m.log.WithError(err).Warn("Failed to allocate UIM client")
					return fmt.Errorf("failed to allocate UIM client: %w", err)
				}
				m.log.Debug("Allocated UIM client")
				m.mu.Lock()
				m.uim = uim
				m.mu.Unlock()

				indCtx, cancel := contextWithMaxTimeout(taskCtx, m.cfg.Timeouts.IndicationRegister)
				defer cancel()
				acceptedMask, registerErr := m.registerUIMIndicationsWithContext(indCtx, uim)
				if registerErr != nil {
					m.log.WithError(registerErr).Warn("Failed to register UIM indications")
					return fmt.Errorf("failed to register UIM indications: %w", registerErr)
				}
				m.log.WithField("requested_mask", m.uimIndicationRegistrationMask()).WithField("accepted_mask", acceptedMask).Info("UIM indications registered")
				return nil
			},
		},
	}
	if err := m.runStartupServiceTasks(ctx, true, coreTasks); err != nil {
		return err
	}

	m.mu.Lock()
	m.ims = nil
	m.imsa = nil
	m.imsp = nil
	m.mu.Unlock()

	auxTasks := []startupServiceTask{
		{
			run: func(taskCtx context.Context) error {
				if m.cfg.DisableWMSInd {
					m.log.Debug("Skipping WMS client allocation")
					return nil
				}
				if !m.hasQMIService(qmi.ServiceWMS) {
					m.log.Debug("Skipping WMS client allocation (modem not supported)")
					return nil
				}
				m.log.Debug("Allocating WMS client...")
				wms, err := m.createWMSService(taskCtx)
				if err != nil {
					m.log.WithError(err).Warn("Failed to allocate WMS client")
					return err
				}
				m.log.Debug("Allocated WMS client")
				m.mu.Lock()
				m.wms = wms
				m.mu.Unlock()
				m.recoverWMSStateWithContext(taskCtx)
				return nil
			},
		},
		{
			run: func(taskCtx context.Context) error {
				if !m.hasQMIService(qmi.ServiceVOICE) {
					m.log.Debug("Skipping VOICE client allocation (modem not supported)")
					return nil
				}
				m.log.Debug("Allocating VOICE client...")
				voice, err := m.createVOICEService(taskCtx)
				if err != nil {
					m.log.WithError(err).Warn("Failed to allocate VOICE client")
					return err
				}
				m.log.Debug("Allocated VOICE client")
				m.mu.Lock()
				m.voice = voice
				m.mu.Unlock()

				if cfg, ok := m.voiceIndicationRegistration(); ok {
					indCtx, cancel := contextWithMaxTimeout(taskCtx, m.cfg.Timeouts.IndicationRegister)
					defer cancel()
					if err := m.registerVOICEIndicationsWithContext(indCtx, cfg); err != nil {
						m.log.WithError(err).Warn("Failed to register VOICE indications")
						return err
					}
				} else {
					m.log.Debug("VOICE indications disabled by config")
				}
				return nil
			},
		},
		{
			run: func(taskCtx context.Context) error {
				// IMS(0x12)是"IMS 各业务使能设置"服务,与 IMSA 的注册状态是两回事。
				// EC20 上 Get IMS Services Enabled Setting 会回 QMI error 3(Internal),
				// 所以调用方不能把它当作必然可用 —— 但客户端本身分配得起来,
				// 留着它才有机会在支持的模组上读写 VoLTE/VoWiFi 使能位。
				if !m.hasQMIService(qmi.ServiceIMS) {
					m.log.Debug("Skipping IMS client allocation (modem not supported)")
					return nil
				}
				m.log.Debug("Allocating IMS client...")
				ims, err := m.createIMSService(taskCtx)
				if err != nil {
					// 分配失败不算错:这批任务本来就以 fatal=false 跑,报错也只是被
					// 丢弃。返回 nil 并在日志里写明"继续但不带这个服务",比返回一个
					// 没人看的 error 诚实。
					m.log.WithError(err).Warn("Failed to allocate IMS client; continuing without IMS control service")
					return nil
				}
				m.log.Debug("Allocated IMS client")
				m.mu.Lock()
				m.ims = ims
				m.mu.Unlock()
				return nil
			},
		},
		{
			run: func(taskCtx context.Context) error {
				// IMSA 是 VoLTE/VoWiFi 注册状态的唯一 QMI 来源(Get IMS Registration
				// Status / Get IMS Services Status),Technology 字段区分 wwan/wlan。
				//
				// 这里以前是无条件 `m.imsa = nil`,注释归因为"该设备族经常返回
				// client-id 分配失败(0x001f)"。0x001f 就是 InvalidServiceType ——
				// 真正的原因是分配前没做能力检查:WMS/VOICE 都有 hasQMIService 守卫,
				// 只有 IMS/IMSA 没有,于是在不暴露该服务的模组上必然失败。
				//
				// 2026-08-06 在六个 EC20(同型号同固件)上实测:cdc-wdm1/2/4 的
				// get-service-version-info 里有 ims/imsa/imsp,wdm0/3/5 没有 ——
				// 差别在于模组最终有没有启用 IMS(由 AT+QCFG="ims" 与运营商 MBN
				// 共同决定,其中 wdm1 的使能位是 0 但电信卡的 MBN 启用了 IMS)。
				// 能力检查一加,失败就不会发生 —— 不支持的模组直接跳过。
				if !m.hasQMIService(qmi.ServiceIMSA) {
					m.log.Debug("Skipping IMSA client allocation (modem not supported)")
					return nil
				}
				m.log.Debug("Allocating IMSA client...")
				imsa, err := m.createIMSAService(taskCtx)
				if err != nil {
					m.log.WithError(err).Warn("Failed to allocate IMSA client; continuing without IMSA control service")
					return nil
				}
				m.log.Debug("Allocated IMSA client")
				m.mu.Lock()
				m.imsa = imsa
				m.mu.Unlock()

				if cfg, ok := m.imsaIndicationRegistration(); ok {
					indCtx, cancel := contextWithMaxTimeout(taskCtx, m.cfg.Timeouts.IndicationRegister)
					defer cancel()
					// 指示注册失败不回滚客户端:主动查询(GetIMSRegistrationStatus)仍然
					// 可用,退化成轮询比彻底没有 IMS 状态好。
					if err := m.registerIMSAIndicationsWithContext(indCtx, imsa, cfg); err != nil {
						m.log.WithError(err).Warn("Failed to register IMSA indications; retaining IMSA client")
					}
				} else {
					m.log.Debug("IMSA indications disabled by config")
				}
				return nil
			},
		},
	}
	_ = m.runStartupServiceTasks(ctx, false, auxTasks)

	// IMSP(IMS Presence)没有调用方,不分配。
	m.imsp = nil

	return nil
}

func (m *Manager) imsaIndicationRegistration() (qmi.IMSAIndicationRegistration, bool) {
	if m.cfg.DisableIMSAInd {
		return qmi.IMSAIndicationRegistration{}, false
	}
	return qmi.IMSAIndicationRegistration{
		RegistrationStatusChanged: true,
		ServicesStatusChanged:     true,
	}, true
}

func (m *Manager) voiceIndicationRegistration() (qmi.VoiceIndicationRegistration, bool) {
	if m.cfg.DisableVOICEInd {
		return qmi.VoiceIndicationRegistration{}, false
	}
	return qmi.VoiceIndicationRegistration{
		CallNotificationEvents:                 true,
		SupplementaryServiceNotificationEvents: true,
		USSDNotificationEvents:                 true,
	}, true
}

// dataFormatTargetForMux returns the WDA data format required by a topology
// with the given default mux. It is pure and side-effect-free so topology
// convergence can test it without a modem.
func dataFormatTargetForMux(muxID uint8) qmi.DataFormat {
	target := qmi.DataFormat{
		LinkProtocol:      qmi.LinkProtocolIP, // 0x02 = Raw IP
		UlDataAggregation: uint32(qmi.DataFormatUlDataAggDisabled),
		DlDataAggregation: uint32(qmi.DataFormatDlDataAggDisabled),
		// EndpointType/InterfaceNumber intentionally left zero (omitted):
		// Get Data Format cannot report endpoint info back (it's an
		// INPUT-only TLV on Set Data Format, and numbered differently
		// there besides -- see DataFormatDetails), so there is nothing
		// this call could have discovered and forwarded here.
	}
	if muxID > 0 {
		target.UlDataAggregation = qmi.DataAggregationQMAP
		target.DlDataAggregation = qmi.DataAggregationQMAP
	}
	return target
}

// dataFormatMatches reports whether current already satisfies target on the
// three fields enableRawIP cares about (link protocol and both aggregation
// directions). Endpoint fields are deliberately excluded: Get Data Format
// never reports them (see DataFormatDetails' doc comment), so current always
// carries zero there regardless of what was actually set.
func dataFormatMatches(current, target qmi.DataFormat) bool {
	return current.LinkProtocol == target.LinkProtocol &&
		current.UlDataAggregation == target.UlDataAggregation &&
		current.DlDataAggregation == target.DlDataAggregation
}

// modemDataFormatMatches reports whether the modem's current WDA data format
// already satisfies target, without mutating anything.
func (m *Manager) modemDataFormatMatches(ctx context.Context, target qmi.DataFormat) (bool, error) {
	if m.wda == nil {
		return false, fmt.Errorf("WDA service not available")
	}
	getCtx, cancel := contextWithMaxTimeout(ctx, m.cfg.Timeouts.StatusCheck)
	defer cancel()
	getDataFormat := m.getDataFormatFn
	if getDataFormat == nil {
		getDataFormat = m.wda.GetDataFormat
	}
	currentFormat, err := getDataFormat(getCtx)
	if err != nil {
		return false, err
	}
	return dataFormatMatches(*currentFormat, target), nil
}

// ensureModemDataFormat makes the modem's own WDA data format (link protocol
// + UL/DL aggregation) match target, reading the current value first so an
// already-correct modem is left untouched.
//
// This is the only place that mutates the modem's aggregation protocol, so
// the kernel-side mux topology and modem-side QMAP framing cannot drift apart.
func (m *Manager) ensureModemDataFormat(ctx context.Context, target qmi.DataFormat) error {
	if m.wda == nil {
		return fmt.Errorf("WDA service not available")
	}
	if matches, err := m.modemDataFormatMatches(ctx, target); err == nil && matches {
		return nil
	}
	setCtx, cancel := contextWithMaxTimeout(ctx, m.cfg.Timeouts.StatusCheck)
	defer cancel()
	setDataFormat := m.setDataFormatFn
	if setDataFormat == nil {
		setDataFormat = m.wda.SetDataFormat
	}
	return setDataFormat(setCtx, target)
}

// enableRawIP enables RawIP mode on the kernel interface.
//
// Modem-side data format belongs to ensureModemDataFormat, driven by the
// declared DataPlaneSpec. Keeping that mutation in one place prevents the
// kernel and modem topology writers from fighting each other.
func (m *Manager) enableRawIP(parent context.Context) error {
	if m.enableRawIPHook != nil {
		return m.enableRawIPHook(parent)
	}

	// 1. Kernel Check (Linux Only) / 1. 内核检查 (仅限Linux)
	// On Windows/Darwin, we don't have sysfs qmi/raw_ip, so we might skip kernel part / 在Windows/Darwin上，没有sysfs qmi/raw_ip，所以跳过内核部分
	// or assume the driver handles it differently. / 或者假设驱动程序以不同方式处理。
	isLinux := runtime.GOOS == "linux"
	ifname := m.cfg.Device.NetInterface
	sysfsPath := filepath.Join("/sys/class/net", ifname, "qmi/raw_ip")
	kernelEnabled := false

	if isLinux {
		// Check if raw_ip sysfs attribute exists / 检查 raw_ip sysfs 属性是否存在
		if _, err := os.Stat(sysfsPath); os.IsNotExist(err) {
			// Not supported by kernel driver, skip / 内核驱动不支持，跳过
			m.log.Warn("Kernel driver does not support raw_ip (sysfs entry missing), skipping kernel config")
		} else {
			// Optimization: Check if already enabled in Kernel / 优化：检查内核中是否已启用
			if content, err := os.ReadFile(sysfsPath); err == nil {
				s := string(content)
				if len(s) > 0 && (s[0] == 'Y' || s[0] == 'y' || s[0] == '1') {
					kernelEnabled = true
				}
			}
		}
	} else {
		// Non-Linux platforms: Assume kernel/driver doesn't need manual raw_ip toggle via sysfs / 非Linux平台：假设内核/驱动不需要通过sysfs手动切换raw_ip
		// or it's always enabled/handled by driver. / 或者它总是由驱动程序启用/处理。
		kernelEnabled = true // The driver handles raw_ip outside sysfs.
	}

	if kernelEnabled {
		m.log.Debug("Kernel raw_ip already enabled, skipping")
		return nil
	}

	// Enable Raw IP in kernel (Linux Only).
	if isLinux && !kernelEnabled {
		// Check again if file exists before writing / 在写入之前再次检查文件是否存在
		if _, err := os.Stat(sysfsPath); os.IsNotExist(err) {
			return nil // Skip if not supported / 如果不支持则跳过
		}

		m.log.Info("Enabling Raw IP in kernel...")

		// Ensure interface is down before changing mode (sometimes required) / 确保在更改模式之前接口已关闭 (有时是必需的)
		if err := netcfg.BringDown(ifname); err != nil {
			m.log.WithError(err).Warn("Failed to bring down interface for Raw IP switch")
		}

		if err := os.WriteFile(sysfsPath, []byte("Y"), 0644); err != nil {
			// Try 'Y' with newline just in case / 尝试带换行符的 'Y' 以防万一
			if err2 := os.WriteFile(sysfsPath, []byte("Y\n"), 0644); err2 != nil {
				return fmt.Errorf("failed to write to raw_ip sysfs: %w", err)
			}
		}

		// Bring interface back up? configureNetwork will do it later. / 重新启动接口？ configureNetwork稍后会做。
		m.log.Info("Raw IP mode enabled successfully in kernel")
	}

	return nil
}

// LeasedServices are QMI service handles for an external caller (e.g. a
// second PDN such as a VoLTE IMS bearer) that needs to reach QMI without
// opening a second connection to the modem's control device.
//
// Opening a second raw connection to the same cdc-wdm device is unsafe, not
// just wasteful: the kernel driver has no way to route each response to the
// reader that sent the matching request, so two readers on one device split
// and steal each other's responses (observed: a GET_VERSION_INFO response
// meant for the second connection delivered to the first, both connections
// timing out and the modem misdiagnosed as reset). Worse, if the second
// connection's client issues a CTL SYNC (many QMI client implementations do
// this on open, to clear residual client-ids from a crashed previous
// process), the modem releases every client-id on the device — silently
// killing the first connection's UIM/NAS/DMS/WMS/VOICE clients too. See
// ADR-0008 / the qmi-go S1 change.
//
// WDS is a genuine lease: its own independent client-id, released by
// Close. QMI client-id is the correct multiplexing unit for a second data
// session — that is what it is for — and this Manager's own WDS/WDSV6
// already share one *qmi.Client with UIM/DMS/NAS/WMS/VOICE this same way.
//
// WDA and NAS are borrowed references to this Manager's own already-open
// instances instead, NOT independent leases — Close does not release them.
// WDA in particular was measured refusing a second client-id on real
// hardware (QMI_CTL_GET_CLIENT_ID for WDA returned QMI_PROTOCOL_ERROR_
// INTERNAL while this Manager's own WDA client-id already existed): unlike
// WDS, WDA manages device-global configuration (data format/aggregation),
// not a per-session resource, and at least this modem's firmware enforces
// that as "one WDA client at a time" rather than merely "one writer,
// please" at the application layer. Sharing the instance is safe for what
// callers need it for here — WDA is used read-only by this package's own
// callers (a data-format query) — and NAS likewise (a diagnostic
// cell-location query); see ADR-0008.
type LeasedServices struct {
	WDA *qmi.WDAService // borrowed; Close does not release it
	WDS *qmi.WDSService // owned by this lease; Close releases its client-id
	NAS *qmi.NASService // borrowed; Close does not release it
}

// Close releases the WDS client-id this lease owns. WDA and NAS are
// borrowed references to this Manager's own services and are not touched.
// Safe to call once; safe to call with WDS nil (a lease that failed before
// WDS was assigned has nothing to release).
func (l *LeasedServices) Close() error {
	if l == nil || l.WDS == nil {
		return nil
	}
	return l.WDS.Close()
}

// LeaseServices returns this Manager's own WDA and NAS instances (borrowed,
// not independently leased — see LeasedServices' doc comment for why) plus
// a freshly leased, independent WDS client-id for a second data session.
// Returns an error if this Manager has no open client yet (Init/Connect has
// not run), or if its own WDA/NAS instances are not allocated yet —
// callers that need this at IMS-runtime-start time can rely on worker
// bootstrap always running Init first, and on calling
// EnsureDataPlaneTopology (which allocates WDA) before this.
//
// If the underlying client is later replaced by a core recovery cycle, the
// returned services become stale (calls fail with a connection-closed
// error rather than hanging) — same failure mode a caller's own previously
// separate connection would have hit on a modem-side reset, not a
// regression. Callers that must survive a core recovery should re-lease
// after detecting that failure; S1 does not add proactive invalidation.
func (m *Manager) LeaseServices(ctx context.Context) (*LeasedServices, error) {
	m.mu.RLock()
	client := m.client
	wda := m.wda
	nas := m.nas
	m.mu.RUnlock()
	if client == nil {
		return nil, errors.New("qmi manager: no open QMI client to lease services from")
	}
	if wda == nil {
		return nil, errors.New("qmi manager: WDA client not allocated yet (call EnsureDataPlaneTopology first)")
	}
	if nas == nil {
		return nil, errors.New("qmi manager: NAS client not allocated yet")
	}

	wds, err := qmi.NewWDSServiceWithContext(ctx, client)
	if err != nil {
		return nil, fmt.Errorf("qmi manager: lease WDS client failed: %w", err)
	}
	return &LeasedServices{WDA: wda, WDS: wds, NAS: nas}, nil
}

func (m *Manager) checkSIM() error {
	if m != nil && m.checkSIMHook != nil {
		return m.checkSIMHook()
	}
	// Bound the whole operation -- including the card-access gate wait --
	// by the SIMCheck timeout, not just the inner UIM/DMS calls. Otherwise a
	// card IO quiet window held abnormally long (e.g. a stuck IMS PDN
	// bring-up) makes checkSIM() hang forever instead of degrading
	// gracefully, since context.Background() never cancels the gate-wait.
	ctx, cancel := m.opContext(m.cfg.Timeouts.SIMCheck)
	defer cancel()
	_, err := withCardAccessValue(m, ctx, func() (struct{}, error) {
		status := qmi.SIMAbsent
		var err error

		// Try UIM service first (modern modems) / 优先尝试UIM服务 (现代modem)
		if m.uim != nil {
			status, err = m.uim.GetCardStatus(ctx)
			if err == nil {
				m.log.Infof("SIM status (UIM): %s", status)
			}
		}

		// Fallback to DMS if UIM failed or not ready / 如果UIM失败或未就绪，回退到DMS
		if err != nil || status != qmi.SIMReady {
			dmsStatus, dmsErr := withDMSRecoveryValue(m, "checkSIM.GetSIMStatus", func(dms *qmi.DMSService) (qmi.SIMStatus, error) {
				return dms.GetSIMStatus(ctx)
			})
			if dmsErr == nil {
				status = dmsStatus
				m.log.Infof("SIM status (DMS): %s", status)
			} else if err == nil {
				err = dmsErr
			}
		}

		if err != nil {
			return struct{}{}, err
		}

		if status == qmi.SIMPINRequired && m.cfg.PINCode != "" {
			m.log.Info("Verifying PIN...")
			if err := m.withDMSRecovery("checkSIM.VerifyPIN", func(dms *qmi.DMSService) error {
				return dms.VerifyPIN(ctx, m.cfg.PINCode)
			}); err != nil {
				return struct{}{}, fmt.Errorf("PIN verification failed: %w", err)
			}
			m.log.Info("PIN verified successfully")
		}

		return struct{}{}, nil
	})
	return err
}

func (m *Manager) cleanup() {
	// Temporary IMS probes use the shared QMI transport and own a WDS client
	// ID. Stop or core recovery must drain them before this method clears and
	// closes the shared client.
	m.blockIMSProbes()
	// Use timeout context for cleanup operations / 使用超时上下文进行清理操作
	m.stopScheduledTimers()
	// Two separate budgets on purpose. Releasing the secondary PDNs is network
	// I/O and can burn the whole allowance on an unresponsive modem; the
	// netdev cleanup that follows is what actually removes qmimux interfaces
	// and must not be left with the leftovers. Sharing one budget starved
	// exactly the step that has to run (observed on real hardware: both qmap
	// and netcfg timed out after the PDN close ate the allowance).
	pdnCtx, cancelPDN := m.opContext(m.cfg.Timeouts.Stop)
	// Secondary PDNs own independent WDS clients and muxes, but share this
	// manager's transport. Release them before clearing the shared services.
	m.closeManagedPDNSessions(pdnCtx)
	cancelPDN()

	cleanupCtx, cancel := m.opContext(m.cfg.Timeouts.Stop)
	defer cancel()
	m.dataPlane.mu.Lock()
	m.dataPlane.snapshot = DataPlaneSnapshot{}
	m.dataPlane.masterInterface = ""
	m.dataPlane.mu.Unlock()

	m.mu.Lock()
	wds := m.wds
	wdsV6 := m.wdsV6
	nas := m.nas
	dms := m.dms
	uim := m.uim
	wda := m.wda
	wms := m.wms
	ims := m.ims
	imsa := m.imsa
	imsp := m.imsp
	voice := m.voice
	client := m.client
	handleV4 := m.handleV4
	handleV6 := m.handleV6
	ifname := m.cfg.Device.NetInterface

	muxIface := m.muxIface
	masterIface := m.masterIface
	if masterIface == "" {
		masterIface = m.cfg.Device.NetInterface
	}

	m.wds = nil
	m.wdsV6 = nil
	m.nas = nil
	m.dms = nil
	m.uim = nil
	m.wda = nil
	m.wms = nil
	m.ims = nil
	m.imsa = nil
	m.imsp = nil
	m.voice = nil
	m.client = nil
	m.handleV4 = 0
	m.handleV6 = 0
	m.settings = nil
	m.muxIface = ""
	m.masterIface = ""
	m.markControlNotReadyLocked("cleanup")
	m.markCoreNotReadyLocked("cleanup", nil)
	m.wmsTransportStatus = 0
	m.wmsTransportKnown = false
	m.wmsTransportUnsupported = false
	m.wmsTransportQueryError = ""
	m.wmsLastTransportWarn = ""
	m.wmsLastTransportWarnAt = time.Time{}
	m.wmsRoutesKnown = false
	m.wmsLastNASRegistered = false
	m.wmsLastNASRegisteredKnown = false
	m.wmsReadinessRefreshPending = false
	m.mu.Unlock()

	cleanupTasks := make([]cleanupTask, 0, 4)

	if muxIface != "" || masterIface != "" {
		cleanupTasks = append(cleanupTasks, cleanupTask{
			name: "qmap",
			// 主机侧 netlink 操作，不经 QMI 传输、也无法中途打断，所以这里
			// 明确不收 ctx：跑到一半被 runCleanupTasks 放弃时它仍会跑完，
			// 只是调用方不再等。保护它的是上面那份独立预算，不是取消。
			// 这一步负责移除残留 qmimux，是"退出不留 netdev"的最后防线，
			// 不能为了早退而中途返回。
			run: func(context.Context) error {
				var err error
				if muxIface != "" {
					err = errors.Join(
						netcfg.FlushAddresses(muxIface),
						netcfg.BringDown(muxIface),
					)
				}
				if masterIface != "" {
					_, reconcileErr := netcfg.ReconcileResidualMux(masterIface, nil)
					err = errors.Join(err, reconcileErr)
				}
				return err
			},
		})
	}

	// Disconnect data call with timeout / 带超时断开数据呼叫
	if handleV4 != 0 && wds != nil {
		cleanupTasks = append(cleanupTasks, cleanupTask{
			name: "stop-wds-v4",
			run: func(ctx context.Context) error {
				return wds.StopNetworkInterface(ctx, handleV4)
			},
		})
	}
	if handleV6 != 0 && wdsV6 != nil {
		cleanupTasks = append(cleanupTasks, cleanupTask{
			name: "stop-wds-v6",
			run: func(ctx context.Context) error {
				return wdsV6.StopNetworkInterface(ctx, handleV6)
			},
		})
	}

	if ifname != "" {
		cleanupTasks = append(cleanupTasks, cleanupTask{
			name: "netcfg",
			// 同 qmap：主机侧 netlink，不可打断，故意不收 ctx。
			run: func(context.Context) error {
				return errors.Join(
					netcfg.FlushAddresses(ifname),
					netcfg.BringDown(ifname),
				)
			},
		})
	}

	runCleanupTasks(cleanupCtx, m.log, cleanupTasks)

	// Release clients / 释放客户端
	if wds != nil {
		wds.Close()
	}
	if wdsV6 != nil {
		wdsV6.Close()
	}
	if nas != nil {
		nas.Close()
	}
	if dms != nil {
		dms.Close()
	}
	if uim != nil {
		uim.Close()
	}
	if wda != nil {
		wda.Close()
	}
	if wms != nil {
		wms.Close()
	}
	if ims != nil {
		ims.Close()
	}
	if imsa != nil {
		imsa.Close()
	}
	if imsp != nil {
		imsp.Close()
	}
	if voice != nil {
		voice.Close()
	}

	if client != nil {
		client.Close()
	}
}

type cleanupTask struct {
	name string
	run  func(context.Context) error
}

type cleanupTaskResult struct {
	name string
	err  error
}

func runCleanupTasks(ctx context.Context, log Logger, tasks []cleanupTask) []cleanupTaskResult {
	if len(tasks) == 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if log == nil {
		log = NewNopLogger()
	}

	resultCh := make(chan cleanupTaskResult, len(tasks))
	pending := make(map[string]struct{}, len(tasks))
	for i, task := range tasks {
		if task.name == "" {
			task.name = fmt.Sprintf("task-%d", i)
		}
		pending[task.name] = struct{}{}
		go func(task cleanupTask) {
			if task.run == nil {
				resultCh <- cleanupTaskResult{name: task.name}
				return
			}
			resultCh <- cleanupTaskResult{name: task.name, err: task.run(ctx)}
		}(task)
	}

	results := make([]cleanupTaskResult, 0, len(tasks))
	for len(pending) > 0 {
		select {
		case result := <-resultCh:
			if _, ok := pending[result.name]; !ok {
				continue
			}
			delete(pending, result.name)
			results = append(results, result)
			if result.err != nil && !errors.Is(result.err, context.Canceled) {
				log.Warnf("Cleanup task %s failed: %v", result.name, result.err)
			}
		case <-ctx.Done():
			err := ctx.Err()
			for name := range pending {
				result := cleanupTaskResult{name: name, err: err}
				results = append(results, result)
				log.Warnf("Cleanup task %s timed out: %v", name, err)
			}
			return results
		}
	}
	return results
}

// ============================================================================
// Event Loop / 事件循环
// ============================================================================

func internalEventBit(evt internalEvent) uint32 {
	if evt < 0 || evt >= 32 {
		return 0
	}
	return 1 << uint(evt)
}

// pendingEventPriority defines drain order when multiple coalesced overflow
// events are pending simultaneously. Shutdown, recovery, and reconnect triggers
// take precedence over periodic checks and indication debouncing.
var pendingEventPriority = [...]internalEvent{
	eventStop,
	eventModemReset,
	eventStart,
	eventCheckFull,
	eventCheckTargeted,
	eventPacketStatusChanged,
	eventServingSystemChanged,
}

func (m *Manager) lifecycleContext() context.Context {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	ctx := m.ctx
	m.mu.RUnlock()
	return ctx
}

func (m *Manager) lifecycleStopping() bool {
	if m == nil {
		return true
	}
	m.mu.RLock()
	ctx := m.ctx
	stopping := m.state == StateStopping
	m.mu.RUnlock()
	return stopping || (ctx != nil && ctx.Err() != nil)
}

func (m *Manager) ensureEventWakeChLocked() chan struct{} {
	if m.eventWakeCh == nil {
		m.eventWakeCh = make(chan struct{}, 1)
	}
	return m.eventWakeCh
}

func (m *Manager) resetEventQueue() {
	if m == nil {
		return
	}
	m.eventQueueMu.Lock()
	m.pendingEvents = 0
	if m.eventWakeCh != nil {
		select {
		case <-m.eventWakeCh:
		default:
		}
	}
	m.eventQueueMu.Unlock()

	if m.eventCh != nil {
		for {
			select {
			case <-m.eventCh:
			default:
				return
			}
		}
	}
}

// enqueueEvent enqueues evt for eventLoop without ever blocking on a full
// m.eventCh or hanging during shutdown.
//
// When m.eventCh has capacity, evt is sent directly. When m.eventCh is full
// (or nil), evt is coalesced into m.pendingEvents and wakes eventLoop via
// eventWakeCh so critical state-transition signals such as eventStart and
// eventModemReset are never lost even when the channel is saturated or when
// enqueued synchronously from inside eventLoop.
func (m *Manager) enqueueEvent(evt internalEvent) (accepted bool, coalescedDuplicate bool) {
	if m.lifecycleStopping() {
		return false, false
	}

	if m.eventCh != nil {
		select {
		case m.eventCh <- evt:
			return true, false
		default:
		}
	}

	bit := internalEventBit(evt)
	if bit == 0 {
		return false, false
	}

	m.eventQueueMu.Lock()
	alreadyPending := (m.pendingEvents & bit) != 0
	m.pendingEvents |= bit
	wakeCh := m.ensureEventWakeChLocked()
	m.eventQueueMu.Unlock()

	select {
	case wakeCh <- struct{}{}:
	default:
	}
	return true, alreadyPending
}

func (m *Manager) dequeuePendingEvent() (internalEvent, bool) {
	m.eventQueueMu.Lock()
	defer m.eventQueueMu.Unlock()

	if m.pendingEvents == 0 {
		return 0, false
	}
	for _, evt := range pendingEventPriority {
		bit := internalEventBit(evt)
		if (m.pendingEvents & bit) != 0 {
			m.pendingEvents &^= bit
			return evt, true
		}
	}
	m.pendingEvents = 0
	return 0, false
}

func (m *Manager) eventLoop() {
	defer m.wg.Done()

	ctx := m.lifecycleContext()
	m.eventQueueMu.Lock()
	wakeCh := m.ensureEventWakeChLocked()
	m.eventQueueMu.Unlock()

	var doneCh <-chan struct{}
	if ctx != nil {
		doneCh = ctx.Done()
	}

	checkTimer := time.NewTimer(jitteredFullCheckInterval(m.cfg.HealthPolicy.FullCheckInterval))
	defer checkTimer.Stop()

	for {
		if ctx != nil && ctx.Err() != nil {
			return
		}

		// Drain coalesced overflow events first (preserving priority for
		// reconnect/recovery triggers), while also draining at most one ready
		// buffered event from m.eventCh per overflow iteration so sustained
		// indication bursts cannot starve m.eventCh.
		if evt, ok := m.dequeuePendingEvent(); ok {
			m.handleEvent(evt)
			if ctx != nil && ctx.Err() != nil {
				return
			}
			select {
			case <-doneCh:
				return
			case chEvt := <-m.eventCh:
				if ctx != nil && ctx.Err() != nil {
					return
				}
				m.handleEvent(chEvt)
			default:
			}
			continue
		}

		select {
		case <-doneCh:
			return

		case evt := <-m.eventCh:
			if ctx != nil && ctx.Err() != nil {
				return
			}
			m.handleEvent(evt)

		case <-wakeCh:
			// Coalesced pending event(s) will be drained at the top of the loop.

		case <-checkTimer.C:
			if ctx != nil && ctx.Err() != nil {
				return
			}
			m.doStatusCheck(true)
			checkTimer.Reset(jitteredFullCheckInterval(m.cfg.HealthPolicy.FullCheckInterval))
		}
	}
}

func (m *Manager) handleEvent(evt internalEvent) {
	switch evt {
	case eventStart:
		_ = m.doConnect()

	case eventStop:
		m.doDisconnect()

	case eventCheckFull:
		m.doStatusCheck(true)

	case eventCheckTargeted:
		m.doStatusCheck(false)

	case eventPacketStatusChanged, eventServingSystemChanged:
		m.log.Debug("Received indication - scheduling status check")
		m.scheduleTargetedCheck()

	case eventModemReset:
		m.handleModemResetEvent()
	}
}

func (m *Manager) handleModemResetEvent() {
	if m == nil {
		return
	}

	m.modemResetMu.Lock()
	if m.modemResetRecovering {
		m.modemResetPending = true
		m.resetCoalesced.Add(1)
		m.modemResetMu.Unlock()
		m.log.Debug("Skip duplicated modem reset event while recovery is running")
		return
	}
	m.modemResetRecovering = true
	m.modemResetPending = false
	m.modemResetMu.Unlock()

	m.log.Warn("Modem reset detected!")
	recovered := m.doRecoverFromModemReset()

	m.modemResetMu.Lock()
	m.modemResetRecovering = false
	pending := m.modemResetPending
	m.modemResetPending = false
	m.modemResetMu.Unlock()

	if pending {
		if recovered {
			m.log.Warn("Processing coalesced modem reset event after previous recovery")
		} else {
			m.log.Warn("Processing coalesced modem reset event after failed recovery attempt")
		}
		m.enqueueModemResetEvent("pending_after_recovery")
	}
}

func (m *Manager) openClientAndAllocateServices(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if runtime.GOOS == "linux" {
		rawIPPath := filepath.Join("/sys/class/net", m.cfg.Device.NetInterface, "qmi/raw_ip")
		if b, err := os.ReadFile(rawIPPath); err == nil && len(b) > 0 {
			if b[0] != 'Y' && b[0] != 'y' && b[0] != '1' {
				if err := os.WriteFile(rawIPPath, []byte("Y"), 0); err != nil {
					m.log.WithError(err).Warn("Failed to enable kernel raw_ip")
				}
			}
		}
	}

	const maxAttempts = 4
	var lastErr error

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		initCtx, cancel := contextWithMaxTimeout(ctx, m.cfg.Timeouts.Init)
		client, err := qmi.NewClientWithOptions(initCtx, m.cfg.Device.ControlPath, m.cfg.ClientOptions)
		if err != nil {
			cancel()
			lastErr = fmt.Errorf("failed to open QMI device: %w", err)
		} else {
			m.mu.Lock()
			m.client = client
			m.mu.Unlock()

			err = m.allocateServices(initCtx)
			cancel()
			if err == nil {
				return nil
			}
			lastErr = err

			client.Close()
			m.mu.Lock()
			if m.client == client {
				m.client = nil
			}
			m.mu.Unlock()
		}

		var timeoutErr *qmi.TimeoutError
		shouldRetry := errors.As(lastErr, &timeoutErr) || errors.Is(lastErr, context.DeadlineExceeded)
		if !shouldRetry || attempt == maxAttempts {
			return lastErr
		}

		delay := time.Duration(attempt) * 2 * time.Second
		m.log.WithError(lastErr).Warnf("QMI init failed, retrying in %v (%d/%d)", delay, attempt, maxAttempts)
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return ctx.Err()
		case <-timer.C:
		}
	}

	return lastErr
}

func (m *Manager) doRecoverFromModemReset() bool {
	m.mu.RLock()
	desiredConnection := m.desiredConnection
	isStopping := m.state == StateStopping
	m.mu.RUnlock()
	if isStopping {
		return false
	}

	m.recoverAttempts.Add(1)
	// Recovery disconnects the default data call before cleanup. Do not let
	// that modem-side operation overlap an independent IMS probe call.
	m.blockIMSProbes()
	m.doDisconnect()
	m.cleanup()
	m.snapshot.Reset()
	m.mu.Lock()
	m.markControlNotReadyLocked("recover_reinit_services")
	m.markCoreNotReadyLocked("recover_reinit_services", nil)
	m.mu.Unlock()

	openErr := error(nil)
	if m.openClientAndAllocateServicesHook != nil {
		openErr = m.openClientAndAllocateServicesHook(context.Background())
	} else {
		openErr = m.openClientAndAllocateServices(context.Background())
	}
	if openErr != nil {
		m.log.WithError(openErr).Warn("Failed to reinitialize QMI after modem reset")
		m.mu.Lock()
		m.markControlNotReadyLocked("recover_reinit_services")
		m.markCoreNotReadyLocked("recover_reinit_services", openErr)
		m.mu.Unlock()
		m.setState(StateDisconnected)
		if m.isControlDeviceGone() {
			m.log.WithError(openErr).Warn("Control device node missing; emitting device_removed terminal event")
			m.recoverCount = 0
			m.recoverFirstFailAt = time.Time{}
			m.emitEvent(Event{Type: EventRecoveryExhausted, State: StateDisconnected, Error: openErr, Reason: "device_removed"})
			return false
		}
		m.scheduleRecoverRetry("reinit_failed")
		return false
	}
	if err := m.recoverDeclaredDataPlaneAfterModemReset(); err != nil {
		// The QMI control core can be usable even when the host-side data
		// topology is temporarily unavailable. Keep core recovery successful;
		// QMAP-dependent callers will reject the degraded snapshot explicitly.
		m.log.WithError(err).Warn("QMI core recovered but data-plane convergence failed")
	}
	m.mu.Lock()
	m.markControlReadyLocked("recover_control_ready")
	m.mu.Unlock()

	checkSIMErr := error(nil)
	if m.checkSIMHook != nil {
		checkSIMErr = m.checkSIMHook()
	} else {
		checkSIMErr = m.checkSIM()
	}
	if checkSIMErr != nil {
		m.log.WithError(checkSIMErr).Warn("SIM check failed after modem reset")
	}

	m.mu.Lock()
	m.markCoreNotReadyLocked("recover_wait_reset_quiet", nil)
	m.mu.Unlock()
	quietCtx, quietCancel := m.opContext(m.modemResetQuietWindow + time.Second)
	quietErr := m.waitResetQuietWindow(quietCtx)
	quietCancel()
	if quietErr != nil {
		m.mu.Lock()
		m.markCoreNotReadyLocked("recover_wait_reset_quiet", quietErr)
		m.mu.Unlock()
		m.log.WithError(quietErr).Warn("QMI reset quiet-window gate not satisfied")
		if !m.hasPendingModemReset() {
			m.scheduleRecoverRetry("quiet_window")
		}
		return false
	}

	m.mu.Lock()
	m.markCoreNotReadyLocked("recover_wait_identity", nil)
	m.mu.Unlock()
	identityTimeout := m.cfg.Timeouts.SIMCheck
	if identityTimeout <= 0 {
		identityTimeout = defaultTimeouts.SIMCheck
	}
	identityCtx, identityCancel := m.opContext(identityTimeout)
	identityErr := m.waitIdentityReadable(identityCtx)
	identityCancel()
	if identityErr != nil {
		m.log.WithError(identityErr).Warn("QMI identity gate not satisfied after reset recovery (core recovery proceeds anyway)")
	}

	m.recoverCount = 0
	m.recoverFirstFailAt = time.Time{}
	m.recoverBackoffMs.Store(0)
	m.recoverSuccess.Add(1)

	m.mu.Lock()
	m.markCoreReadyLocked("recover_converged")
	m.imsProbeBlocked = false
	m.mu.Unlock()
	m.setState(StateDisconnected)
	if desiredConnection && m.cfg.AutoReconnect {
		m.scheduleAfter(2*time.Second, func() {
			m.enqueueEvent(eventStart)
		})
	} else {
		m.log.Info("QMI core recovered without reconnecting data plane")
	}

	return true
}

// recoverDeclaredDataPlaneAfterModemReset restores the topology declared by
// the caller after cleanup has cleared the runtime snapshot and QMI services
// have been allocated again. This must not be conditional on desiredConnection:
// VoLTE can own a secondary PDN while the default data call is intentionally
// disabled (NoDial), and that PDN still needs a live QMAP topology.
func (m *Manager) recoverDeclaredDataPlaneAfterModemReset() error {
	if m == nil || m.dataPlaneDisabled() {
		return nil
	}
	spec := m.declaredDataPlaneSpec()
	if spec.Mode == "" {
		return nil
	}

	timeout := m.cfg.Timeouts.Init
	if timeout <= 0 {
		timeout = defaultTimeouts.Init
	}
	ctx, cancel := m.opContext(timeout)
	defer cancel()
	snapshot, err := m.ConvergeDataPlane(ctx, spec)
	if err != nil {
		return fmt.Errorf("qmi manager: recover declared data-plane topology: %w", err)
	}
	if spec.Mode == DataPlaneModeQMAP && snapshot.Mode != DataPlaneModeQMAP {
		m.log.WithField("requested_mode", spec.Mode).
			WithField("actual_mode", snapshot.Mode).
			WithField("degraded_reason", snapshot.DegradedReason).
			Warn("QMI reset recovery restored control core with degraded data-plane topology")
	}
	return nil
}

func (m *Manager) hasPendingModemReset() bool {
	m.modemResetMu.Lock()
	defer m.modemResetMu.Unlock()
	return m.modemResetPending
}

func (m *Manager) waitResetQuietWindow(ctx context.Context) error {
	window := m.modemResetQuietWindow
	if window <= 0 {
		window = defaultModemResetQuietWindow
	}
	deadline := time.Now().Add(window)
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		if m.hasPendingModemReset() {
			return fmt.Errorf("detected coalesced modem reset during quiet window")
		}
		if time.Now().After(deadline) {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("quiet window wait timed out: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

func (m *Manager) waitIdentityReadable(ctx context.Context) error {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()

	var lastErr error
	tryProbe := func() bool {
		probeCtx, cancel := contextWithMaxTimeout(ctx, 2*time.Second)
		defer cancel()
		if iccid, err := m.GetICCIDStrictLive(probeCtx); err == nil && strings.TrimSpace(iccid) != "" {
			return true
		} else if err != nil {
			lastErr = fmt.Errorf("read ICCID failed: %w", err)
		}
		if imsi, err := m.GetIMSIStrictLive(probeCtx); err == nil && strings.TrimSpace(imsi) != "" {
			return true
		} else if err != nil {
			lastErr = fmt.Errorf("read IMSI failed: %w", err)
		}
		return false
	}

	if tryProbe() {
		return nil
	}
	for {
		select {
		case <-ctx.Done():
			if lastErr == nil {
				lastErr = ctx.Err()
			}
			return fmt.Errorf("identity not readable before deadline: %w", lastErr)
		case <-ticker.C:
			if tryProbe() {
				return nil
			}
		}
	}
}

// isControlDeviceGone 仅在配置了控制口路径且该节点确实不存在时返回 true。
func (m *Manager) isControlDeviceGone() bool {
	path := m.cfg.Device.ControlPath
	if path == "" {
		return false
	}
	if _, err := os.Stat(path); os.IsNotExist(err) {
		return true
	}
	return false
}

// recoveryExhausted 判断核心恢复是否应放弃重试（仅在策略启用时返回 true）。
func (m *Manager) recoveryExhausted() bool {
	p := m.cfg.RecoveryPolicy
	if p.MaxRecoverAttempts > 0 && m.recoverCount > p.MaxRecoverAttempts {
		return true
	}
	if p.MaxRecoverElapsed > 0 && !m.recoverFirstFailAt.IsZero() &&
		time.Since(m.recoverFirstFailAt) >= p.MaxRecoverElapsed {
		return true
	}
	return false
}

func (m *Manager) scheduleRecoverRetry(reason string) {
	m.recoverCount++
	if m.recoverFirstFailAt.IsZero() {
		m.recoverFirstFailAt = time.Now()
	}
	if m.recoveryExhausted() {
		m.log.WithField("reason", reason).
			WithField("attempts", m.recoverCount).
			Warn("Core recovery exhausted; emitting terminal event and stopping retries")
		m.recoverCount = 0
		m.recoverFirstFailAt = time.Time{}
		m.emitEvent(Event{Type: EventRecoveryExhausted, State: StateDisconnected, Reason: "recovery_exhausted"})
		return
	}
	delay := m.getRecoverDelay()
	m.log.WithField("reason", reason).Infof("Will retry reinit with backoff in %v (attempt=%d)", delay, m.recoverCount)
	m.scheduleAfter(delay, func() {
		m.enqueueModemResetEvent("recover_retry")
	})
}

func (m *Manager) getRecoverDelay() time.Duration {
	attempt := m.recoverCount
	if attempt <= 0 {
		attempt = 1
	}

	delay := recoverBackoffBase
	for i := 1; i < attempt; i++ {
		if delay >= recoverBackoffMax {
			delay = recoverBackoffMax
			break
		}
		delay *= 2
		if delay > recoverBackoffMax {
			delay = recoverBackoffMax
			break
		}
	}

	// add jitter in range [-20%, +20%]
	jitterRange := time.Duration(float64(delay) * recoverBackoffJitterRatio)
	if jitterRange > 0 {
		jitter := time.Duration(rand.Int63n(int64(jitterRange)*2+1)) - jitterRange
		delay += jitter
	}
	if delay < 100*time.Millisecond {
		delay = 100 * time.Millisecond
	}

	m.recoverBackoffMs.Store(uint64(delay / time.Millisecond))
	return delay
}

// jitteredFullCheckInterval 在 base 基础上加 ±fullCheckJitterRatio 的随机抖动。
// base<=0 时回退到 defaultHealthPolicy.FullCheckInterval。
func jitteredFullCheckInterval(base time.Duration) time.Duration {
	if base <= 0 {
		base = defaultHealthPolicy.FullCheckInterval
	}
	jitterRange := time.Duration(float64(base) * fullCheckJitterRatio)
	if jitterRange <= 0 {
		return base
	}
	jitter := time.Duration(rand.Int63n(int64(jitterRange)*2+1)) - jitterRange
	result := base + jitter
	if result <= 0 {
		return base
	}
	return result
}

func (m *Manager) doConnect() error {
	m.dataOpMu.Lock()
	defer m.dataOpMu.Unlock()
	return m.doConnectLocked()
}

func (m *Manager) doConnectLocked() error {
	return m.doConnectLockedContext(context.Background())
}

func (m *Manager) doConnectLockedContext(parent context.Context) (resultErr error) {
	defer func() { m.cleanupFailedDefaultDataCall(resultErr) }()

	m.mu.Lock()
	guard := m.defaultDataGuard
	if guard != nil && !guard() {
		m.mu.Unlock()
		return context.Canceled
	}
	if !m.desiredConnection {
		m.mu.Unlock()
		return nil
	}
	if m.state == StateConnected || m.state == StateStopping {
		m.mu.Unlock()
		return nil
	}
	if m.state == StateConnecting {
		m.mu.Unlock()
		return nil
	}
	m.state = StateConnecting
	m.mu.Unlock()

	dialCtx, cancelDial := m.opContext(m.cfg.Timeouts.Dial)
	defer cancelDial()
	stopParent := context.AfterFunc(parent, cancelDial)
	defer stopParent()

	// EnsureDataPlaneTopology allocates WDA/WDS(V6), cleans up crash-residual
	// mux state, and brings the declared topology to a stable snapshot
	// established and renamed -- everything doConnect used to do inline
	// here. Extracted so a sibling IMS PDN (VoLTE) that needs this same
	// topology can call it too, independent of whether this default
	// connection ever dials (see EnsureDataPlaneTopology's own doc comment).
	if err := m.EnsureDataPlaneTopology(dialCtx); err != nil {
		m.handleDialFailure(err)
		return err
	}

	if m.wds == nil && m.wdsV6 == nil {
		err := fmt.Errorf("wds service not available")
		m.log.Error("WDS service not available")
		m.handleDialFailure(err)
		return err
	}

	// ========== 多路拨号 (QMAP) 绑定 ==========
	topology, masterIface := m.defaultDataPlaneTarget()
	if topology.Mode == DataPlaneModeQMAP && topology.DefaultMuxID > 0 {
		binding, err := m.defaultMuxBinding()
		if err != nil {
			// In QMAP mode, dialing without a mux binding can produce an IP
			// address with no usable traffic and corrupt a sibling mux stream.
			m.log.WithError(err).Error("默认数据连接无法确定 QMAP 绑定端点，放弃本次拨号")
			m.handleDialFailure(err)
			return err
		}
		m.log.Infof("多路拨号模式: MuxID=%d, ProfileIndex=%d, 物理网卡=%s, 端点=%d",
			binding.MuxID, m.cfg.ProfileIndex, masterIface, binding.EpIfID)

		if m.wds != nil {
			ctx, cancel := m.opContext(m.cfg.Timeouts.Dial)
			if err := m.wds.BindMuxDataPort(ctx, binding); err != nil {
				m.log.WithError(err).Error("WDS IPv4 BindMuxDataPort 失败")
				// 非致命，继续
			} else {
				m.log.Infof("WDS IPv4 已绑定 MuxID=%d", binding.MuxID)
			}
			cancel()
		}

		// 如果有 IPv6 WDS，也需要绑定
		if m.wdsV6 != nil {
			ctx, cancel := m.opContext(m.cfg.Timeouts.Dial)
			if err := m.wdsV6.BindMuxDataPort(ctx, binding); err != nil {
				m.log.WithError(err).Warn("WDS IPv6 BindMuxDataPort 失败")
			} else {
				m.log.Infof("WDS IPv6 已绑定 MuxID=%d", binding.MuxID)
			}
			cancel()
		}
	}

	// 设置 ProfileIndex (多路模式和非多路模式都可用)
	if m.cfg.ProfileIndex > 0 {
		if m.wds != nil {
			m.wds.ProfileIndex = m.cfg.ProfileIndex
		}
		if m.wdsV6 != nil {
			m.wdsV6.ProfileIndex = m.cfg.ProfileIndex
		}
		m.log.Infof("使用 Profile Index=%d", m.cfg.ProfileIndex)
	}

	// Log current signal and registration for context / 记录当前信号和注册状态以便调试
	if sig, err := m.getSignalStrength(dialCtx); err == nil {
		m.emitSignalUpdate(sig)
		if sig != nil {
			m.log.Infof("Signal: RSSI=%d, RSRP=%d, RSRQ=%d", sig.RSSI, sig.RSRP, sig.RSRQ)
		}
	}
	if ss, err := m.getServingSystem(dialCtx); err == nil {
		if ss != nil {
			m.log.Infof("Network: %s (%d-%d) Tech:%d", ss.RegistrationState, ss.MCC, ss.MNC, ss.RadioInterface)
		}
	}

	// Check registration / 检查注册状态
	if registered, regErr := withNASRecoveryValue(m, "doConnect.IsRegistered", func(nas *qmi.NASService) (bool, error) {
		return nas.IsRegistered(dialCtx)
	}); regErr == nil {
		if !registered {
			m.log.Info("Waiting for network registration...")
			// Don't fail - continue and let the dial fail if not registered / 不报错 - 继续执行，让拨号过程去处理未注册的情况
		}
	} else {
		m.log.WithError(regErr).Debug("Failed to query registration state before dialing")
	}

	// Start IPv4 / IPv6 data calls / 启动 IPv4 / IPv6 数据呼叫。
	// 任一拨通就继续；IPv4 被拒（如只给 IPv6 的网络）时照样拨 IPv6，见 dialDualStack。
	// 回 NoEffect（模组上这个族已有会话）时先停掉再拨一次，见 dialRecoveringNoEffect。
	dialV4 := func() (uint32, error) {
		m.log.Info("Starting IPv4 data call...")
		return dialRecoveringNoEffect(func() (uint32, error) {
			return m.startDefaultDataCall(dialCtx, m.wds, qmi.IpFamilyV4)
		}, func() error {
			m.log.Warn("IPv4 data call already exists (NoEffect), stopping it before redial")
			return m.stopExistingPacketDataCall(dialCtx, m.wds)
		})
	}
	var dialV6 func() (uint32, error)
	if m.wdsV6 != nil {
		dialV6 = func() (uint32, error) {
			m.log.Info("Starting IPv6 data call...")
			return dialRecoveringNoEffect(func() (uint32, error) {
				return m.startDefaultDataCall(dialCtx, m.wdsV6, qmi.IpFamilyV6)
			}, func() error {
				m.log.Warn("IPv6 data call already exists (NoEffect), stopping it before redial")
				return m.stopExistingPacketDataCall(dialCtx, m.wdsV6)
			})
		}
	}
	dial := dialDualStack(m.cfg.EnableIPv4, m.cfg.EnableIPv6, dialV4, dialV6)
	if dial.err != nil {
		m.log.WithError(dial.err).Error("Data call dial failed")
		m.handleDialFailure(dial.err)
		return dial.err
	}
	if dial.v4Err != nil {
		m.log.WithError(dial.v4Err).Warn("IPv4 dial failed, continuing with IPv6 only")
	}
	if dial.v6Err != nil {
		m.log.WithError(dial.v6Err).Warn("IPv6 dial failed, continuing with IPv4 only")
	}
	if dial.handleV4 != 0 {
		m.handleV4 = dial.handleV4
		m.log.Infof("IPv4 connected, handle=0x%08x", dial.handleV4)
	}
	if dial.handleV6 != 0 {
		m.handleV6 = dial.handleV6
		m.log.Infof("IPv6 connected, handle=0x%08x", dial.handleV6)
	}
	if err := m.verifyDefaultDataCurrent(dialCtx); err != nil {
		m.handleDialFailure(err)
		return err
	}

	// Get IP settings and configure interface / 获取IP设置并配置接口
	if err := m.configureNetwork(); err != nil {
		m.log.WithError(err).Error("Network configuration failed")
		m.handleDialFailure(err)
		return err
	}
	if err := m.verifyDefaultDataCurrent(dialCtx); err != nil {
		m.handleDialFailure(err)
		return err
	}

	m.setState(StateConnected)
	m.mu.Lock()
	m.connectedDataPlaneGeneration = topology.Generation
	m.mu.Unlock()
	m.retryCount = 0
	m.log.Info("Connection established successfully!")

	// Emit connected event / 发送连接事件
	m.mu.RLock()
	settings := m.settings
	m.mu.RUnlock()
	m.emitEvent(Event{Type: EventConnected, State: StateConnected, Settings: settings})

	return nil
}

// defaultDataPlaneTarget returns the published topology snapshot and physical
// master. Consumers must use this runtime result instead of Config.
func (m *Manager) defaultDataPlaneTarget() (DataPlaneSnapshot, string) {
	m.dataPlane.mu.Lock()
	defer m.dataPlane.mu.Unlock()
	return m.dataPlane.snapshot, m.dataPlane.masterInterface
}

// defaultMuxBinding builds the default QMAP binding using the endpoint
// discovered from the physical master rather than a modem-specific constant.
func (m *Manager) defaultMuxBinding() (qmi.MuxBinding, error) {
	snapshot, master := m.defaultDataPlaneTarget()
	if master == "" {
		master = m.cfg.Device.NetInterface
	}
	endpointIfID, err := m.resolvedPDNOps().discoverEndpoint(master)
	if err != nil {
		return qmi.MuxBinding{}, fmt.Errorf("qmi manager: discover data endpoint for %s: %w", master, err)
	}
	return qmi.MuxBinding{
		EpType:     0x02, // HSUSB
		EpIfID:     endpointIfID,
		MuxID:      snapshot.DefaultMuxID,
		ClientType: 1, // Tethered
	}, nil
}

func (m *Manager) configureNetwork() error {
	var networkMTUv4, networkMTUv6 int
	var active4, active6 bool
	// Configure IP/DNS/routes on the interface published by topology
	// convergence. Under QMAP the physical master only carries the muxes.
	topology, master := m.defaultDataPlaneTarget()
	ifname := topology.DefaultInterface
	if ifname == "" {
		ifname = m.cfg.Device.NetInterface
	}
	if master == "" {
		master = m.cfg.Device.NetInterface
	}
	m.log.Infof("Configuring network interface %s...", ifname)

	// 多路拨号时也要确保物理网卡是 up 的
	if topology.Mode == DataPlaneModeQMAP && ifname != master {
		if err := netcfg.BringUp(master); err != nil {
			m.log.WithError(err).Warn("Failed to bring master interface up")
		}
	}

	// Bring interface up / 启动接口
	if err := netcfg.BringUp(ifname); err != nil {
		m.log.WithError(err).Warn("Failed to bring interface up")
	}

	// 1. IPv4 Configuration / 1. IPv4配置
	if m.wds != nil {
		m.log.Debug("Querying IPv4 runtime settings...")
		ctx, cancel := m.opContext(m.cfg.Timeouts.StatusCheck)
		settings, err := m.wds.GetRuntimeSettings(ctx, qmi.IpFamilyV4)
		cancel()
		if err != nil {
			m.log.WithError(err).Warn("Failed to get IPv4 settings")
		} else {
			m.mu.Lock()
			m.settings = settings
			m.mu.Unlock()

			if settings.IPv4Address != nil {
				prefix, _ := settings.IPv4Subnet.Size()
				if prefix == 0 {
					prefix = 32
				}
				m.log.Infof("Configuring IPv4: %s/%d via %s (DNS: %v, %v)",
					settings.IPv4Address, prefix, settings.IPv4Gateway,
					settings.IPv4DNS1, settings.IPv4DNS2)

				if err := netcfg.SetIPAddress(ifname, settings.IPv4Address, prefix); err != nil {
					m.log.WithError(err).Error("Failed to set IPv4 address")
				}

				// Add default route (unless disabled) / 添加默认路由 (除非被禁用)
				if !m.cfg.NoRoute {
					if settings.IPv4Gateway != nil && !settings.IPv4Gateway.Equal(net.IPv4zero) {
						m.log.Infof("Adding IPv4 route via %s", settings.IPv4Gateway)
						if err := netcfg.AddDefaultRoute(ifname, settings.IPv4Gateway); err != nil {
							m.log.WithError(err).Error("Failed to add IPv4 default route")
						}
					} else {
						m.log.Info("Adding direct IPv4 default route")
						netcfg.AddDefaultRouteDirect(ifname, false)
					}
				} else {
					m.log.Info("Skipping default route (--no-route)")
				}

				if !m.cfg.NoDNS {
					dns1 := ""
					dns2 := ""
					if settings.IPv4DNS1 != nil {
						dns1 = settings.IPv4DNS1.String()
					}
					if settings.IPv4DNS2 != nil {
						dns2 = settings.IPv4DNS2.String()
					}
					if dns1 != "" {
						m.log.Infof("Configuring DNS: %s, %s", dns1, dns2)
						netcfg.UpdateResolvConf(dns1, dns2)
					}
				} else {
					m.log.Info("Skipping DNS configuration (--no-dns)")
				}

				networkMTUv4, active4 = settings.MTU, true
			}
		}
	}

	// 2. IPv6 Configuration / 2. IPv6配置
	if m.wdsV6 != nil {
		m.log.Debug("Querying IPv6 runtime settings...")
		ctx, cancel := m.opContext(m.cfg.Timeouts.StatusCheck)
		settingsV6, err := m.wdsV6.GetRuntimeSettings(ctx, qmi.IpFamilyV6)
		cancel()
		if err != nil {
			m.log.WithError(err).Warn("Failed to get IPv6 settings")
		} else {
			// Merge IPv6 fields into m.settings so Settings() exposes both
			// families regardless of whether the IPv4 leg is active.
			// IPv6需要合并进m.settings，这样无论IPv4是否启用，Settings()都能返回双栈信息。
			m.mu.Lock()
			if m.settings == nil {
				m.settings = &qmi.RuntimeSettings{}
			}
			m.settings.IPv6Address = settingsV6.IPv6Address
			m.settings.IPv6Prefix = settingsV6.IPv6Prefix
			m.settings.IPv6Gateway = settingsV6.IPv6Gateway
			m.settings.IPv6DNS1 = settingsV6.IPv6DNS1
			m.settings.IPv6DNS2 = settingsV6.IPv6DNS2
			if m.settings.MTU == 0 {
				m.settings.MTU = settingsV6.MTU
			}
			m.mu.Unlock()

			if settingsV6.IPv6Address != nil {
				networkMTUv6, active6 = settingsV6.MTU, true
				m.log.Infof("Configuring IPv6: %s/%d", settingsV6.IPv6Address, settingsV6.IPv6Prefix)
				if err := netcfg.SetIPv6Address(ifname, settingsV6.IPv6Address, int(settingsV6.IPv6Prefix)); err != nil {
					m.log.WithError(err).Error("Failed to set IPv6 address")
				}
				if !m.cfg.NoRoute {
					if settingsV6.IPv6Gateway != nil {
						m.log.Infof("Adding IPv6 route via %s", settingsV6.IPv6Gateway)
						netcfg.AddDefaultRoute(ifname, settingsV6.IPv6Gateway)
					} else {
						m.log.Info("Adding direct IPv6 default route")
						netcfg.AddDefaultRouteDirect(ifname, true)
					}
				}
			}
		}
	}

	mtu, mtuErr := defaultDataMTU(networkMTUv4, networkMTUv6, m.cfg.DataMTUv4, m.cfg.DataMTUv6, active4, active6)
	if mtuErr != nil {
		return mtuErr
	} else if mtu > 0 {
		if err := m.resolvedNetcfgOps().setMTU(ifname, mtu); err != nil {
			return errors.New("应用默认数据MTU失败")
		}
	}
	// Final check: ensure up / 最后检查: 确保接口已启动
	netcfg.BringUp(ifname)
	m.log.Info("Network configuration completed")
	return nil
}

// netcfgOps injects the host network mutations used when tearing down the
// default connection, making the physical-master invariant testable without
// requiring root privileges.
type netcfgOps struct {
	setMTU         func(string, int) error
	flushAddresses func(string) error
	flushRoutes    func(string) error
	bringDown      func(string) error
}

func (m *Manager) resolvedNetcfgOps() netcfgOps {
	ops := m.netcfgOps
	if ops.setMTU == nil {
		ops.setMTU = netcfg.SetMTU
	}
	if ops.flushAddresses == nil {
		ops.flushAddresses = netcfg.FlushAddresses
	}
	if ops.flushRoutes == nil {
		ops.flushRoutes = netcfg.FlushRoutes
	}
	if ops.bringDown == nil {
		ops.bringDown = netcfg.BringDown
	}
	return ops
}

// defaultDataInterface returns the netdev the default data connection owns:
// the mux under QMAP, the physical interface under Native.
func (m *Manager) defaultDataInterface() string {
	topology, _ := m.defaultDataPlaneTarget()
	if target := topology.DefaultInterface; target != "" {
		return target
	}
	return m.cfg.Device.NetInterface
}

// flushDefaultDataAddresses drops the addresses on the default connection's
// own netdev, without touching its link state or the physical master.
//
// Under QMAP the default connection's address lives on the mux, so flushing
// the physical master (as this code used to) left a dead address on the mux
// forever after a carrier-side disconnect, and cleared nothing useful.
func (m *Manager) flushDefaultDataAddresses() {
	target := m.defaultDataInterface()
	if err := m.resolvedNetcfgOps().flushAddresses(target); err != nil {
		m.log.WithError(err).Debug("清理默认数据网卡地址失败")
	}
}

// teardownDefaultDataInterface clears only the default connection's netdev.
// Under QMAP the published default interface is a mux, while Native publishes
// the physical interface and has no sibling PDN to protect.
func (m *Manager) teardownDefaultDataInterface() {
	target := m.defaultDataInterface()
	ops := m.resolvedNetcfgOps()
	if err := ops.flushAddresses(target); err != nil {
		m.log.WithError(err).Debug("清理默认数据网卡地址失败")
	}
	if err := ops.flushRoutes(target); err != nil {
		m.log.WithError(err).Debug("清理默认数据网卡路由失败")
	}
	if err := ops.bringDown(target); err != nil {
		m.log.WithError(err).Debug("关闭默认数据网卡失败")
	}
}

func (m *Manager) doDisconnect() {
	m.dataOpMu.Lock()
	defer m.dataOpMu.Unlock()
	_ = m.doDisconnectLocked()
}

func (m *Manager) doDisconnectLocked() error {

	m.log.Info("Disconnecting...")
	ctx, cancel := m.opContext(m.cfg.Timeouts.Stop)
	defer cancel()
	return m.doDisconnectWithContextLocked(ctx)
}

// doDisconnectWithContextLocked tears down the default data call while the
// caller owns dataOpMu. It always clears local handles, even when a modem
// StopNetworkInterface request fails, and returns the collected QMI errors so
// transactional callers can decide whether to commit a new configuration.
func (m *Manager) doDisconnectWithContextLocked(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	var errs []error

	if m.handleV4 != 0 {
		if m.wds != nil {
			if err := m.wds.StopNetworkInterface(ctx, m.handleV4); err != nil {
				errs = append(errs, fmt.Errorf("stop IPv4 data call: %w", err))
			}
		}
		m.handleV4 = 0
	}
	if m.handleV6 != 0 {
		if m.wdsV6 != nil {
			if err := m.wdsV6.StopNetworkInterface(ctx, m.handleV6); err != nil {
				errs = append(errs, fmt.Errorf("stop IPv6 data call: %w", err))
			}
		}
		m.handleV6 = 0
	}

	m.teardownDefaultDataInterface()

	m.mu.Lock()
	m.settings = nil
	m.connectedDataPlaneGeneration = 0
	m.mu.Unlock()

	m.setState(StateDisconnected)

	// Emit disconnected event / 发送断开连接事件
	m.emitEvent(Event{Type: EventDisconnected, State: StateDisconnected})
	return errors.Join(errs...)
}

func (m *Manager) doStatusCheck(full bool) {
	m.mu.RLock()
	if m.isRotating {
		m.mu.RUnlock()
		return // Skip check during rotation / 轮换期间跳过检查
	}
	currentState := m.state
	desiredConnection := m.desiredConnection
	client := m.client
	m.mu.RUnlock()

	if currentState == StateStopping || currentState == StateDisconnected {
		return
	}

	if client == nil {
		return
	}

	m.statusChecks.Add(1)
	ctx, cancel := m.opContext(m.cfg.Timeouts.StatusCheck)
	defer cancel()

	// 1. Log Signal Strength & Registration / 1. 记录信号强度和注册状态
	if full {
		sig, err := m.getSignalStrength(ctx)
		if err == nil {
			m.emitSignalUpdate(sig)
			if sig != nil {
				m.log.Infof("Signal: RSSI=%d, RSRP=%d, RSRQ=%d", sig.RSSI, sig.RSRP, sig.RSRQ)
			}
		}
		ss, err := m.getServingSystem(ctx)
		if err == nil {
			if ss != nil {
				// 周期主动查询也回填快照，避免仅依赖 indication 导致状态陈旧。
				m.snapshot.updateServingFromQuery(ss)
				m.log.Infof("Network: %s (MCC:%d MNC:%d) Tech:%d", ss.RegistrationState, ss.MCC, ss.MNC, ss.RadioInterface)
			}
		}
	}

	// 2. Query connection status / 2. 查询连接状态
	status, err := m.getPacketServiceState(ctx)
	if err != nil {
		m.log.WithError(err).Debug("Status query failed")
		return
	}

	if status == qmi.StatusConnected {
		if currentState != StateConnected {
			m.log.Info("Connection restored")
			m.configureNetwork()
			m.setState(StateConnected)
			m.retryCount = 0
			m.mu.RLock()
			settings := m.settings
			m.mu.RUnlock()
			m.emitEvent(Event{Type: EventConnected, State: StateConnected, Settings: settings})
		} else {
			// Smart Check: Verify IP consistency (match C version) / 智能检查: 验证IP一致性 (匹配C版本逻辑)
			shouldVerifyIP := full
			if !shouldVerifyIP && m.cfg.HealthPolicy.IPConsistencyInterval > 0 {
				m.mu.RLock()
				lastIPCheck := m.lastIPCheck
				m.mu.RUnlock()
				shouldVerifyIP = time.Since(lastIPCheck) >= m.cfg.HealthPolicy.IPConsistencyInterval
			}
			if shouldVerifyIP {
				if err := m.verifyIPConsistency(); err != nil {
					m.log.WithError(err).Warn("IP consistency check failed - triggering redial")
					m.doDisconnect()
					if m.cfg.AutoReconnect && desiredConnection && !m.lifecycleStopping() {
						m.emitEvent(Event{Type: EventReconnecting, State: StateDisconnected, Error: err})
						m.enqueueEvent(eventStart)
					}
				} else {
					m.mu.Lock()
					m.lastIPCheck = time.Now()
					m.mu.Unlock()
				}
			}
		}
	} else if status == qmi.StatusDisconnected {
		if currentState == StateConnected {
			m.log.Warn("Connection lost!")
			m.handleV4 = 0
			m.handleV6 = 0
			m.flushDefaultDataAddresses()
			m.setState(StateDisconnected)
			m.emitEvent(Event{Type: EventDisconnected, State: StateDisconnected})

			// Trigger reconnect
			if m.cfg.AutoReconnect && desiredConnection && !m.lifecycleStopping() {
				m.emitEvent(Event{Type: EventReconnecting, State: StateDisconnected})
				m.enqueueEvent(eventStart)
			}
		}
	}
}

func (m *Manager) verifyIPConsistency() error {
	// 只核对 IPv4：没有 IPv4 会话（只连着 IPv6，见 dialDualStack）时没什么可比，跳过 ——
	// 不然取不到 / 取到空的 IPv4 设置都可能被当成「不一致」触发重拨。
	if m.wds == nil || m.settings == nil || m.handleV4 == 0 {
		return nil
	}

	// Get fresh settings from modem / 从 modem获取最新设置
	ctx, cancel := m.opContext(m.cfg.Timeouts.StatusCheck)
	defer cancel()
	newSettings, err := m.wds.GetRuntimeSettings(ctx, qmi.IpFamilyV4)
	if err != nil {
		return err
	}

	// Compare with recorded IP / 与记录的IP进行比较
	if !newSettings.IPv4Address.Equal(m.settings.IPv4Address) {
		return fmt.Errorf("local IP %s != modem IP %s", m.settings.IPv4Address, newSettings.IPv4Address)
	}

	return nil
}

func (m *Manager) handleDialFailure(err error) {
	m.setState(StateDisconnected)
	m.emitEvent(Event{Type: EventDialFailed, State: StateDisconnected, Error: err})

	m.mu.RLock()
	desiredConnection := m.desiredConnection
	reconfiguringData := m.reconfiguringData
	m.mu.RUnlock()
	if reconfiguringData || !m.cfg.AutoReconnect || !desiredConnection {
		return
	}

	delay := m.getRetryDelay()
	m.retryCount++
	if m.retryCount == m.cfg.RetryPolicy.RadioResetAfter {
		// Radio reset is device-wide and would destroy an active secondary
		// PDN such as the VoLTE IMS bearer. The default connection may retry,
		// but it cannot reset the radio while another owner is live.
		if m.hasActiveManagedPDN() {
			m.log.Warn("默认数据连接重试已达射频复位阈值，但存在活跃的次级 PDN(如 VoLTE IMS 承载)，跳过射频复位")
		} else {
			go m.RadioReset()
		}
	}
	m.emitEvent(Event{Type: EventReconnecting, State: StateDisconnected, Error: err})
	m.log.Infof("Will retry in %v (%d/%d)", delay, m.retryCount, len(m.retryDelays))
	m.reconnectScheduled.Add(1)

	m.scheduleAfter(delay, func() {
		m.enqueueEvent(eventStart)
	})
}

func (m *Manager) getRetryDelay() time.Duration {
	if m.retryCount < len(m.retryDelays) {
		return m.retryDelays[m.retryCount]
	}
	return m.retryDelays[len(m.retryDelays)-1]
}

// ============================================================================
// Indication Handler
// ============================================================================

func (m *Manager) indicationHandler() {
	defer m.wg.Done()

	ctx := m.lifecycleContext()
	waitCtx := ctx
	var doneCh <-chan struct{}
	if ctx != nil {
		doneCh = ctx.Done()
	} else {
		waitCtx = context.Background()
	}

	for {
		if ctx != nil && ctx.Err() != nil {
			return
		}

		m.mu.RLock()
		client := m.client
		m.mu.RUnlock()

		if client == nil {
			if err := sleepWithContext(waitCtx, 200*time.Millisecond); err != nil {
				return
			}
			continue
		}

		eventsCh := client.Events()
	readEvents:
		for {
			select {
			case <-doneCh:
				return
			case evt, ok := <-eventsCh:
				if !ok {
					if err := sleepWithContext(waitCtx, 200*time.Millisecond); err != nil {
						return
					}
					break readEvents
				}
				if ctx != nil && ctx.Err() != nil {
					return
				}
				m.handleIndication(evt)
			}
		}
	}
}

func (m *Manager) handleIndication(evt qmi.Event) {
	if shouldLogRawIndication(evt) {
		m.log.Debugf("Indication: type=%d service=0x%02x msg=0x%04x", evt.Type, uint8(evt.ServiceID), evt.MessageID)
	}

	switch evt.Type {
	case qmi.EventPacketServiceStatusChanged:
		event := m.qmiIndicationEvent(EventPacketServiceStatusChanged, evt)
		if evt.Packet != nil {
			status, err := qmi.ParsePacketServiceStatusIndication(evt.Packet)
			if err != nil {
				m.log.WithError(err).Warn("Failed to parse WDS packet service status indication")
			} else {
				event.PacketServiceStatus = status
			}
		}
		m.emitEvent(event)
		m.enqueueEvent(eventPacketStatusChanged)

	case qmi.EventServingSystemChanged:
		event := m.qmiIndicationEvent(EventServingSystemChanged, evt)
		var previousServing *qmi.ServingSystem
		if evt.Packet != nil {
			// SysInfoInd 独立拆出补充网络动态快照
			if evt.MessageID == qmi.NASSysInfoInd {
				if sysInfo, err := qmi.ParseSysInfoIndication(evt.Packet); err == nil {
					m.snapshot.updateSysInfo(sysInfo)
				}
			}

			hasServingTLV := qmi.FindTLV(evt.Packet.TLVs, 0x01) != nil
			hasPLMNTLV := qmi.FindTLV(evt.Packet.TLVs, 0x12) != nil
			if hasServingTLV || hasPLMNTLV {
				info, err := qmi.ParseServingSystemIndication(evt.Packet)
				if err != nil {
					m.log.WithError(err).Warn("Failed to parse NAS serving system indication")
				} else {
					if hasPLMNTLV && info.MCC == 0 && info.MNC == 0 {
						// 过滤基带偶发的无效 PLMN，防止缓存被冲刷
						hasPLMNTLV = false
					}
					current, _ := m.snapshot.ServingSystem()
					previousServing = current

					isChanged := false
					if current != nil {
						if hasServingTLV {
							if info.RegistrationState != current.RegistrationState {
								isReg1 := info.RegistrationState == qmi.RegStateRegistered || info.RegistrationState == qmi.RegStateRoaming
								isReg2 := current.RegistrationState == qmi.RegStateRegistered || current.RegistrationState == qmi.RegStateRoaming
								if !(isReg1 && isReg2) {
									isChanged = true
								}
							}
							if info.PSAttached != current.PSAttached ||
								info.RadioInterface != current.RadioInterface {
								isChanged = true
							}
							if !hasPLMNTLV {
								info.MCC = current.MCC
								info.MNC = current.MNC
							}
						}
						if hasPLMNTLV {
							// 过滤基带偶尔抽风上报的无效(全0) PLMN，避免误判和冲刷掉真实缓存
							if (info.MCC != 0 || info.MNC != 0) && (info.MCC != current.MCC || info.MNC != current.MNC) {
								isChanged = true
							}
							if !hasServingTLV {
								info.RegistrationState = current.RegistrationState
								info.PSAttached = current.PSAttached
								info.RadioInterface = current.RadioInterface
							}
						}
					} else {
						isChanged = true
						if !hasServingTLV {
							info.RegistrationState = qmi.RegStateUnknown
						}
					}

					if !isChanged {
						return
					}

					m.log.Debugf("NAS serving indication TLVs: has_0x01=%v has_0x12=%v", hasServingTLV, hasPLMNTLV)
					event.ServingSystem = info
					switch {
					case hasServingTLV && hasPLMNTLV:
						m.log.Debug("NAS serving indication merge: apply registration+plmn")
						m.snapshot.updateServingRegistration(info)
						m.snapshot.updateServingPLMN(info.MCC, info.MNC)
					case hasServingTLV:
						m.log.Debug("NAS serving indication merge: apply registration only")
						m.snapshot.updateServingRegistration(info)
					case hasPLMNTLV:
						m.log.Debug("NAS serving indication merge: apply plmn only")
						m.snapshot.updateServingPLMN(info.MCC, info.MNC)
					}
				}
			}
		}
		if event.ServingSystem != nil {
			m.mu.Lock()
			notify := m.regNotify
			m.mu.Unlock()
			if event.ServingSystem.RegistrationState == qmi.RegStateRegistered && notify != nil {
				select {
				case notify <- true:
				default:
				}
			}
			if (event.ServingSystem.RegistrationState == qmi.RegStateRegistered || event.ServingSystem.RegistrationState == qmi.RegStateRoaming) && event.ServingSystem.PSAttached {
				m.maybeRefreshWMSReadiness("serving-system-recovered")
			}
			m.maybeSchedulePostRegRefresh(previousServing, event.ServingSystem, "serving_indication")
		}
		m.emitEvent(event)
		m.enqueueEvent(eventServingSystemChanged)

	case qmi.EventNASOperatorNameChanged:
		event := m.qmiIndicationEvent(EventNASOperatorNameChanged, evt)
		event.TLVMeta = packetTLVMeta(evt.Packet)
		if evt.Packet != nil {
			if info, err := qmi.ParseOperatorNameIndication(evt.Packet); err == nil {
				event.NASOperatorName = info
				m.snapshot.updateNASOperatorName(info)
			} else {
				m.log.WithError(err).Warn("Failed to parse NAS operator name indication")
			}
		}
		m.emitEvent(event)

	case qmi.EventNASNetworkTimeChanged:
		event := m.qmiIndicationEvent(EventNASNetworkTimeChanged, evt)
		event.TLVMeta = packetTLVMeta(evt.Packet)
		if evt.Packet != nil {
			if info, err := qmi.ParseNetworkTimeIndication(evt.Packet); err == nil {
				event.NASNetworkTime = info
				m.snapshot.updateNASNetworkTime(info)
			} else {
				m.log.WithError(err).Warn("Failed to parse NAS network time indication")
			}
		}
		m.emitEvent(event)

	case qmi.EventNASSignalInfoChanged:
		event := m.qmiIndicationEvent(EventNASSignalInfoChanged, evt)
		event.TLVMeta = packetTLVMeta(evt.Packet)
		if evt.Packet != nil {
			if info, err := qmi.ParseSignalInfoIndication(evt.Packet); err == nil {
				event.NASSignalInfo = info
				m.snapshot.updateNASSignalInfo(info)
			} else {
				m.log.WithError(err).Warn("Failed to parse NAS signal info indication")
			}
		}
		m.emitEvent(event)

	case qmi.EventNASCellLocationInfoChanged:
		event := m.qmiIndicationEvent(EventNASCellLocationInfoChanged, evt)
		event.TLVMeta = packetTLVMeta(evt.Packet)
		if evt.Packet != nil {
			if info, err := qmi.ParseCellLocationInfoIndication(evt.Packet); err == nil {
				event.NASCellLocationInfo = info
				m.snapshot.updateNASCellLocationInfo(info)
			} else {
				m.log.WithError(err).Warn("Failed to parse NAS cell location info indication")
			}
		}
		m.emitEvent(event)

	case qmi.EventNASNetworkReject:
		event := m.qmiIndicationEvent(EventNASNetworkReject, evt)
		event.TLVMeta = packetTLVMeta(evt.Packet)
		if evt.Packet != nil {
			if info, err := qmi.ParseNetworkRejectIndication(evt.Packet); err == nil {
				event.NASNetworkReject = info
				m.snapshot.updateNASNetworkReject(info)
			} else {
				m.log.WithError(err).Warn("Failed to parse NAS network reject indication")
			}
		}
		m.emitEvent(event)

	case qmi.EventNASIncrementalNetworkScan:
		event := m.qmiIndicationEvent(EventNASIncrementalNetworkScan, evt)
		event.TLVMeta = packetTLVMeta(evt.Packet)
		if evt.Packet != nil {
			if info, err := qmi.ParseIncrementalNetworkScanIndication(evt.Packet); err == nil {
				event.NASIncrementalNetwork = info
				m.snapshot.updateNASIncrementalScan(info)
			} else {
				m.log.WithError(err).Warn("Failed to parse NAS incremental network scan indication")
			}
		}
		m.emitEvent(event)

	// 已知缺口：本分支只转发 TLV 元数据，**不解析其中的信号强度**，因此
	// NAS Event Report 无法刷新 snapshot 的 RSSI。加上 doStatusCheck 在
	// StateDisconnected 时直接早退（数据未连接的 VoLTE 场景恒成立），RSSI 快照实际上
	// 只由驻网跃迁后的 doPostRegistrationRefresh 写一次。emitSignalUpdate 的
	// HasMeasurement 守卫保证那一次不会写进假值，但"指示驱动的持续刷新"仍然缺失。
	//
	// 补齐它需要按 NAS_EVENT_REPORT_IND 解析信号 TLV（注意 0x10 是有符号 dBm、
	// 0x14 是无符号幅值，符号约定必须实机核对），目前无硬件可验证，故未实现。
	case qmi.EventNASEventReport:
		if isEmptyNASEventReport(evt) {
			return
		}
		event := m.qmiIndicationEvent(EventNASEventReport, evt)
		event.TLVMeta = packetTLVMeta(evt.Packet)
		m.emitEvent(event)

	case qmi.EventModemReset:
		m.emitQMIIndicationEvent(EventModemReset, evt)
		m.enqueueModemResetEvent("qmi_indication")

	case qmi.EventNewMessage:
		m.log.Info("New SMS Indication received")
		if tlv := qmi.FindTLV(evt.Packet.TLVs, 0x10); tlv != nil && len(tlv.Value) >= 5 {
			// 0x10 = MT Message: StorageType (1) + MemoryIndex (4) / 0x10 = MT 消息: 存储类型(1) + 内存索引(4)
			storage := tlv.Value[0]
			index := binary.LittleEndian.Uint32(tlv.Value[1:5])
			m.emitEvent(Event{
				Type:        EventNewSMS,
				State:       m.State(),
				SMSIndex:    index,
				StorageType: storage,
				RawQMIType:  evt.Type,
				ServiceID:   uint8(evt.ServiceID),
				MessageID:   evt.MessageID,
			})
		} else if tlv := qmi.FindTLV(evt.Packet.TLVs, 0x11); tlv != nil && len(tlv.Value) >= 6 {
			// 0x11 = Transfer Route MT Message:
			// AckIndicator(1) + TransactionID(4) + Format(1) + RawDataLen(2) + RawData(...)
			// AckIndicator: 0 = send ACK, 1 = do not send ACK.
			ackRequired := tlv.Value[0] == 0
			transactionID := binary.LittleEndian.Uint32(tlv.Value[1:5])
			format := tlv.Value[5]
			pdu := tlv.Value[6:]
			if len(tlv.Value) >= 8 {
				rawLen := int(binary.LittleEndian.Uint16(tlv.Value[6:8]))
				if rawLen <= len(tlv.Value)-8 {
					pdu = tlv.Value[8 : 8+rawLen]
				}
			}
			// Copy PDU to prevent underlying buffer corruption / 拷贝 PDU 防止底层缓冲区损坏
			pduCopy := make([]byte, len(pdu))
			copy(pduCopy, pdu)
			m.emitEvent(Event{
				Type:             EventNewSMSRaw,
				State:            m.State(),
				Pdu:              pduCopy,
				SMSAckRequired:   ackRequired,
				SMSTransactionID: transactionID,
				SMSFormat:        format,
				RawQMIType:       evt.Type,
				ServiceID:        uint8(evt.ServiceID),
				MessageID:        evt.MessageID,
			})
		} else {
			// Just emit event without index if TLV missing
			m.emitEvent(Event{
				Type:       EventNewSMS,
				State:      m.State(),
				SMSIndex:   0xFFFFFFFF,
				RawQMIType: evt.Type,
				ServiceID:  uint8(evt.ServiceID),
				MessageID:  evt.MessageID,
			})
		}

	case qmi.EventIMSRegistrationStatus:
		info, err := qmi.ParseIMSARegistrationStatusChanged(evt.Packet)
		if err != nil {
			m.log.WithError(err).Warn("Failed to parse IMSA registration status indication")
			return
		}
		m.emitEvent(Event{
			Type:            EventIMSRegistrationStatus,
			State:           m.State(),
			IMSRegistration: info,
			RawQMIType:      evt.Type,
			ServiceID:       uint8(evt.ServiceID),
			MessageID:       evt.MessageID,
		})

	case qmi.EventIMSServicesStatus:
		info, err := qmi.ParseIMSAServicesStatusChanged(evt.Packet)
		if err != nil {
			m.log.WithError(err).Warn("Failed to parse IMSA services status indication")
			return
		}
		m.emitEvent(Event{
			Type:        EventIMSServicesStatus,
			State:       m.State(),
			IMSServices: info,
			RawQMIType:  evt.Type,
			ServiceID:   uint8(evt.ServiceID),
			MessageID:   evt.MessageID,
		})

	case qmi.EventIMSSettingsChanged:
		info, err := qmi.ParseIMSServicesEnabledSetting(evt.Packet)
		if err != nil {
			m.log.WithError(err).Warn("Failed to parse IMS settings changed indication")
			return
		}
		m.emitEvent(Event{
			Type:        EventIMSSettingsChanged,
			State:       m.State(),
			IMSSettings: info,
			RawQMIType:  evt.Type,
			ServiceID:   uint8(evt.ServiceID),
			MessageID:   evt.MessageID,
		})

	case qmi.EventVoiceCallStatus:
		info, err := qmi.ParseVoiceAllCallStatus(evt.Packet)
		if err != nil {
			m.log.WithError(err).Warn("Failed to parse VOICE call status indication")
			return
		}
		m.emitEvent(Event{
			Type:       EventVoiceCallStatus,
			State:      m.State(),
			VoiceCalls: info,
			RawQMIType: evt.Type,
			ServiceID:  uint8(evt.ServiceID),
			MessageID:  evt.MessageID,
		})

	case qmi.EventVoiceSupplementaryService:
		info, err := qmi.ParseVoiceSupplementaryServiceIndication(evt.Packet)
		if err != nil {
			m.log.WithError(err).Warn("Failed to parse VOICE supplementary service indication")
			return
		}
		m.emitEvent(Event{
			Type:               EventVoiceSupplementaryService,
			State:              m.State(),
			VoiceSupplementary: info,
			RawQMIType:         evt.Type,
			ServiceID:          uint8(evt.ServiceID),
			MessageID:          evt.MessageID,
		})

	case qmi.EventVoiceSupplementaryServiceRequest:
		info, err := qmi.ParseVoiceSupplementaryServiceRequestIndication(evt.Packet)
		if err != nil {
			m.log.WithError(err).Warn("Failed to parse VOICE supplementary service request indication")
			return
		}
		m.emitEvent(Event{
			Type:                      EventVoiceSupplementaryServiceRequest,
			State:                     m.State(),
			VoiceSupplementaryRequest: info,
			RawQMIType:                evt.Type,
			ServiceID:                 uint8(evt.ServiceID),
			MessageID:                 evt.MessageID,
		})

	case qmi.EventUSSD:
		info, err := qmi.ParseVoiceUSSDIndication(evt.Packet)
		if err != nil {
			m.log.WithError(err).Warn("Failed to parse VOICE USSD indication")
			return
		}
		m.emitEvent(Event{
			Type:       EventVoiceUSSD,
			State:      m.State(),
			VoiceUSSD:  info,
			RawQMIType: evt.Type,
			ServiceID:  uint8(evt.ServiceID),
			MessageID:  evt.MessageID,
		})

	case qmi.EventVoiceUSSDReleased:
		m.emitEvent(Event{
			Type:       EventVoiceUSSDReleased,
			State:      m.State(),
			RawQMIType: evt.Type,
			ServiceID:  uint8(evt.ServiceID),
			MessageID:  evt.MessageID,
		})

	case qmi.EventVoiceUSSDNoWaitResult:
		info, err := qmi.ParseVoiceUSSDNoWaitIndication(evt.Packet)
		if err != nil {
			m.log.WithError(err).Warn("Failed to parse VOICE USSD no-wait indication")
			return
		}
		m.emitEvent(Event{
			Type:            EventVoiceUSSDNoWaitResult,
			State:           m.State(),
			VoiceUSSDNoWait: info,
			RawQMIType:      evt.Type,
			ServiceID:       uint8(evt.ServiceID),
			MessageID:       evt.MessageID,
		})

	case qmi.EventSimStatusChanged:
		m.snapshot.ResetIdentities(false)
		m.PreWarmIdentities(false)
		m.emitQMIIndicationEvent(EventSimStatusChanged, evt)

	case qmi.EventUIMSessionClosed:
		m.markWMSReadinessStale()
		event := m.qmiIndicationEvent(EventUIMSessionClosed, evt)
		event.TLVMeta = packetTLVMeta(evt.Packet)
		m.emitEvent(event)

	case qmi.EventUIMRefresh:
		m.snapshot.ResetIdentities(false)
		m.PreWarmIdentities(false)
		event := m.qmiIndicationEvent(EventUIMRefresh, evt)
		event.TLVMeta = packetTLVMeta(evt.Packet)
		if evt.Packet != nil {
			info, err := qmi.ParseUIMRefreshIndication(evt.Packet)
			if err != nil {
				m.log.WithError(err).Warn("Failed to parse UIM refresh indication")
			} else {
				m.snapshot.updateUIMRefresh(info)
				event.UIMRefresh = info
			}
		}
		m.emitEvent(event)

	case qmi.EventUIMSlotStatus:
		event := m.qmiIndicationEvent(EventUIMSlotStatus, evt)
		event.TLVMeta = packetTLVMeta(evt.Packet)
		if evt.Packet != nil {
			info, err := qmi.ParseUIMSlotStatusIndication(evt.Packet)
			if err != nil {
				m.log.WithError(err).Warn("Failed to parse UIM slot status indication")
			} else {
				m.snapshot.updateUIMSlotStatus(info)
				event.UIMSlotStatus = info
			}
		}
		m.emitEvent(event)

	case qmi.EventWMSTransportNetworkRegistrationStatus:
		event := m.qmiIndicationEvent(EventWMSTransportNetworkRegistrationStatus, evt)
		if evt.Packet != nil {
			status, err := qmi.ParseWMSTransportNetworkRegistrationStatusIndication(evt.Packet)
			if err != nil {
				m.log.WithError(err).Warn("Failed to parse WMS transport registration status indication")
			} else {
				event.WMSTransportRegistration = status
				m.setWMSTransportState(status, true, false)
			}
		}
		m.emitEvent(event)

	default:
		event := m.qmiIndicationEvent(EventUnknownIndication, evt)
		event.TLVMeta = packetTLVMeta(evt.Packet)
		m.emitEvent(event)
	}
}

func isEmptyNASEventReport(evt qmi.Event) bool {
	return evt.Type == qmi.EventNASEventReport && len(packetTLVMeta(evt.Packet)) == 0
}

func shouldLogRawIndication(evt qmi.Event) bool {
	switch evt.Type {
	case qmi.EventUIMSessionClosed:
		return false
	case qmi.EventNASEventReport:
		return !isEmptyNASEventReport(evt)
	case qmi.EventServingSystemChanged, qmi.EventNASSignalInfoChanged:
		return false
	default:
		return true
	}
}

// ============================================================================
// Radio Reset Recovery
// ============================================================================

// RadioReset performs a radio power cycle to recover from stuck states / 射频重置: 执行射频电源循环以从卡死状态恢复
func (m *Manager) RadioReset() error {
	m.log.Info("Performing radio reset...")
	ctx, cancel := m.opContext(m.cfg.Timeouts.Stop)
	defer cancel()

	if err := m.withDMSRecovery("RadioReset.RadioPowerCycle", func(dms *qmi.DMSService) error {
		// Turn radio off / 关闭射频
		if powerErr := dms.RadioPower(ctx, false); powerErr != nil {
			return fmt.Errorf("failed to turn radio off: %w", powerErr)
		}
		// Turn radio on / 打开射频
		if powerErr := dms.RadioPower(ctx, true); powerErr != nil {
			return fmt.Errorf("failed to turn radio on: %w", powerErr)
		}
		return nil
	}); err != nil {
		return err
	}

	m.log.Info("Radio reset completed")
	return nil
}

// ============================================================================
// SMS Methods / 短信方法
// ============================================================================

// ListSMS lists SMS messages from the specified storage (0=UIM, 1=NV) / ListSMS 从指定的存储中列出短信 (0=UIM, 1=NV)
func (m *Manager) ListSMS(storageType uint8, tag qmi.MessageTagType) ([]struct {
	Index uint32
	Tag   qmi.MessageTagType
}, error) {
	ctx, cancel := m.opContext(m.cfg.Timeouts.Dial)
	defer cancel()
	return withWMSRecoveryValue(m, "ListSMS", func(wms *qmi.WMSService) ([]struct {
		Index uint32
		Tag   qmi.MessageTagType
	}, error) {
		return wms.ListMessages(ctx, storageType, tag)
	})
}

// ReadRawSMS reads a raw SMS message PDU / ReadRawSMS 读取原始短信 PDU
func (m *Manager) ReadRawSMS(storageType uint8, index uint32) ([]byte, error) {
	ctx, cancel := m.opContext(m.cfg.Timeouts.Dial)
	defer cancel()
	return withWMSRecoveryValue(m, "ReadRawSMS", func(wms *qmi.WMSService) ([]byte, error) {
		return wms.RawReadMessage(ctx, storageType, index)
	})
}

// DecodedSMS represents a decoded SMS message / DecodedSMS 代表解码后的短信
type DecodedSMS struct {
	Index     uint32
	Storage   uint8
	Sender    string
	Message   string
	Timestamp time.Time

	// Concat info
	IsConcat    bool
	ConcatRef   int
	ConcatTotal int
	ConcatSeq   int
}

func DecodeIncomingSMSPDU(raw []byte, storageType uint8, index uint32) (*DecodedSMS, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("PDU too short")
	}

	candidates := incomingSMSPDUCandidates(raw)
	if len(candidates) == 0 {
		return nil, fmt.Errorf("PDU decode failed: no supported SMS PDU candidate")
	}

	errs := make([]string, 0, len(candidates))
	for _, candidate := range candidates {
		resp, err := decodeIncomingTPDU(candidate.tpdu, storageType, index)
		if err == nil {
			return resp, nil
		}
		errs = append(errs, fmt.Sprintf("%s: %v", candidate.name, err))
	}
	return nil, fmt.Errorf("PDU decode failed: %s", strings.Join(errs, "; "))
}

type incomingSMSPDUCandidate struct {
	name string
	tpdu []byte
}

func incomingSMSPDUCandidates(raw []byte) []incomingSMSPDUCandidate {
	candidates := make([]incomingSMSPDUCandidate, 0, 3)
	appendCandidate := func(name string, tpduBytes []byte) {
		if !looksLikeDeliverTPDU(tpduBytes) {
			return
		}
		for _, candidate := range candidates {
			if string(candidate.tpdu) == string(tpduBytes) {
				return
			}
		}
		candidates = append(candidates, incomingSMSPDUCandidate{name: name, tpdu: append([]byte(nil), tpduBytes...)})
	}

	appendCandidate("direct_tpdu", raw)

	if tpduBytes, ok := extractFullPDUWithSMSC(raw); ok {
		appendCandidate("full_pdu_smsc", tpduBytes)
	}

	if tpduBytes, ok := extractIncomingRPDataTPDU(raw); ok {
		appendCandidate("rp_data", tpduBytes)
	}

	return candidates
}

func looksLikeDeliverTPDU(tpduBytes []byte) bool {
	return len(tpduBytes) > 0 && tpduBytes[0]&0x03 == 0
}

func extractFullPDUWithSMSC(raw []byte) ([]byte, bool) {
	if len(raw) < 2 {
		return nil, false
	}
	smscLen := int(raw[0])
	if smscLen == 0 {
		if len(raw) <= 1 {
			return nil, false
		}
		return raw[1:], true
	}
	if smscLen < 2 || 1+smscLen >= len(raw) {
		return nil, false
	}
	if raw[1]&0x80 == 0 {
		return nil, false
	}
	return raw[1+smscLen:], true
}

func extractIncomingRPDataTPDU(raw []byte) ([]byte, bool) {
	if len(raw) < 5 || raw[0] != 0x01 {
		return nil, false
	}
	i := 2 // RP-MTI + RP-MR
	if !skipRPAddress(raw, &i) {
		return nil, false
	}
	if !skipRPAddress(raw, &i) {
		return nil, false
	}
	if i >= len(raw) {
		return nil, false
	}
	udLen := int(raw[i])
	i++
	if udLen <= 0 || i+udLen > len(raw) {
		return nil, false
	}
	return raw[i : i+udLen], true
}

func skipRPAddress(raw []byte, i *int) bool {
	if i == nil || *i >= len(raw) {
		return false
	}
	n := int(raw[*i])
	*i = *i + 1
	if *i+n > len(raw) {
		return false
	}
	*i += n
	return true
}

func decodeIncomingTPDU(tpduBytes []byte, storageType uint8, index uint32) (*DecodedSMS, error) {
	if trimmed, ok := trimDeliverTPDUToDeclaredLength(tpduBytes); ok {
		tpduBytes = trimmed
	}

	pd := &tpdu.TPDU{}
	if err := pd.UnmarshalBinary(tpduBytes); err != nil {
		return nil, err
	}

	textBytes, err := sms.Decode([]*tpdu.TPDU{pd})
	if err != nil {
		return nil, err
	}

	resp := &DecodedSMS{
		Index:     index,
		Storage:   storageType,
		Sender:    pd.OA.Number(),
		Message:   string(textBytes),
		Timestamp: pd.SCTS.Time,
	}

	populateConcatInfo(resp, pd)
	return resp, nil
}

func populateConcatInfo(resp *DecodedSMS, pd *tpdu.TPDU) {
	if resp == nil || pd == nil {
		return
	}
	for _, ie := range pd.UDH {
		if ie.ID == 0x00 && len(ie.Data) >= 3 {
			resp.IsConcat = true
			resp.ConcatRef = int(ie.Data[0])
			resp.ConcatTotal = int(ie.Data[1])
			resp.ConcatSeq = int(ie.Data[2])
			return
		}
		if ie.ID == 0x08 && len(ie.Data) >= 4 {
			resp.IsConcat = true
			resp.ConcatRef = int(ie.Data[0])<<8 | int(ie.Data[1])
			resp.ConcatTotal = int(ie.Data[2])
			resp.ConcatSeq = int(ie.Data[3])
			return
		}
	}
}

// ReadSMS reads and decodes an SMS message / ReadSMS 读取并解码短信
func (m *Manager) ReadSMS(storageType uint8, index uint32) (*DecodedSMS, error) {
	raw, err := m.ReadRawSMS(storageType, index)
	if err != nil {
		return nil, err
	}
	return DecodeIncomingSMSPDU(raw, storageType, index)
}

// SendRawSMS sends a raw SMS PDU / SendRawSMS 发送原始短信 PDU
func (m *Manager) SendRawSMS(format uint8, pdu []byte) error {
	ctx, cancel := m.opContext(m.cfg.Timeouts.Dial)
	defer cancel()
	return m.withWMSRecovery("SendRawSMS", func(wms *qmi.WMSService) error {
		return wms.SendRawMessage(ctx, format, pdu)
	})
}

// SendSMS sends a text message / SendSMS 发送文本短信
func (m *Manager) SendSMS(number, text string) error {
	return m.SendSMSWithOptions(number, text, SendSMSOptions{})
}

// SendSMSWithOptions sends a text message with explicit submit encoding options.
func (m *Manager) SendSMSWithOptions(number, text string, opts SendSMSOptions) error {
	pdu, err := m.encodeSMSWithOptions(number, text, opts)
	if err != nil {
		return err
	}

	ctx, cancel := m.opContext(m.cfg.Timeouts.Dial)
	defer cancel()
	return m.withWMSRecovery("SendSMS", func(wms *qmi.WMSService) error {
		return wms.SendRawMessage(ctx, 0x06, pdu)
	})
}

type SMSEncoding string

const (
	SMSEncodingAuto SMSEncoding = "auto"
	SMSEncodingUCS2 SMSEncoding = "ucs2"
)

type SendSMSOptions struct {
	Encoding SMSEncoding
}

func NormalizeSMSEncoding(raw string) (SMSEncoding, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", string(SMSEncodingAuto):
		return SMSEncodingAuto, nil
	case string(SMSEncodingUCS2):
		return SMSEncodingUCS2, nil
	default:
		return "", fmt.Errorf("unsupported SMS encoding: %s", raw)
	}
}

// encodeSMS encodes a text message into a 7-bit PDU format using warthog618/sms / encodeSMS 使用 warthog618/sms 将文本消息编码为 7-bit PDU 格式
func (m *Manager) encodeSMS(number, text string) ([]byte, error) {
	return m.encodeSMSWithOptions(number, text, SendSMSOptions{})
}

func (m *Manager) encodeSMSWithOptions(number, text string, opts SendSMSOptions) ([]byte, error) {
	normalizedNumber := strings.TrimSpace(number)
	encoding, err := NormalizeSMSEncoding(string(opts.Encoding))
	if err != nil {
		return nil, err
	}

	msg := []byte(text)
	options := []sms.EncoderOption{sms.AsSubmit, sms.To(normalizedNumber)}
	if encoding == SMSEncodingUCS2 {
		msg = ucs2.Encode([]rune(text))
		options = append(options, sms.AsUCS2)
	}

	pdus, err := sms.Encode(msg, options...)
	if err != nil {
		return nil, err
	}
	if len(pdus) == 0 {
		return nil, fmt.Errorf("no PDUs generated")
	}
	if isLikelyShortCode(normalizedNumber) {
		da := pdus[0].DA
		da.SetTypeOfNumber(tpdu.TonUnknown)
		da.SetNumberingPlan(tpdu.NpISDN)
		pdus[0].DA = da
	}

	// Marshal the first PDU segment back to binary for QMI
	binaryTPDU, err := pdus[0].MarshalBinary()
	if err != nil {
		return nil, err
	}

	// QMI WMSRawSend expects: [SMSC_Len(1)] + [TPDU]
	// 0x00 means use the default SMSC stored in the SIM/modem
	pduWithSMSC := append([]byte{0x00}, binaryTPDU...)
	return pduWithSMSC, nil
}

func isLikelyShortCode(phone string) bool {
	phone = strings.TrimSpace(phone)
	if phone == "" {
		return false
	}
	if strings.HasPrefix(phone, "+") {
		return false
	}
	digits := strings.TrimLeft(phone, "0123456789")
	return digits == "" && len(phone) <= 6
}

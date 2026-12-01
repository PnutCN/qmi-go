package manager

import (
	"context"
	"net"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iniwex5/qmi-go/pkg/netcfg"
	"github.com/iniwex5/qmi-go/pkg/qmi"
)

func newClosableEventQueueTestClient(t *testing.T, eventBufSize int) (*qmi.Client, chan qmi.Event) {
	t.Helper()
	client := newUIMReadinessTestClient(t)
	v := reflect.ValueOf(client).Elem()

	evCh := make(chan qmi.Event, eventBufSize)
	setUnexportedField(t, v.FieldByName("eventCh"), reflect.ValueOf(evCh))

	c1, c2 := net.Pipe()
	t.Cleanup(func() {
		_ = c1.Close()
		_ = c2.Close()
	})
	setUnexportedField(t, v.FieldByName("conn"), reflect.ValueOf(c1))
	return client, evCh
}

func fillEventCh(ch chan internalEvent, evt internalEvent) int {
	n := 0
	for {
		select {
		case ch <- evt:
			n++
		default:
			return n
		}
	}
}

func assertStopPromptly(t *testing.T, m *Manager, timeout time.Duration) {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		done <- m.Stop()
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Manager.Stop() error = %v", err)
		}
	case <-time.After(timeout):
		t.Fatalf("Manager.Stop() hung for more than %v", timeout)
	}
}

// TestEventLoopPeriodicCheckRunsDirectlyWhenEventChSaturated verifies that
// checkTimer.C inside eventLoop executes doStatusCheck(true) directly instead
// of sending eventCheckFull back into a full m.eventCh (which previously
// caused a permanent self-deadlock), and that Manager.Stop() exits promptly.
func TestEventLoopPeriodicCheckRunsDirectlyWhenEventChSaturated(t *testing.T) {
	client, _ := newClosableEventQueueTestClient(t, 1)

	cfg := normalizeConfig(Config{
		Device: ModemDevice{NetInterface: "wwan0"},
		Timeouts: TimeoutConfig{
			StatusCheck: 200 * time.Millisecond,
			Stop:        200 * time.Millisecond,
		},
		HealthPolicy: HealthPolicy{
			FullCheckInterval:     5 * time.Millisecond,
			IndicationDebounce:    50 * time.Millisecond,
			IPConsistencyInterval: time.Hour,
		},
	})
	m := New(cfg, NewNopLogger())
	m.client = client
	m.coreReady = true
	m.state = StateConnected
	m.netcfgOps = netcfgOps{
		flushAddresses: func(string) error { return nil },
		flushRoutes:    func(string) error { return nil },
		bringDown:      func(string) error { return nil },
	}
	m.querySignalStrength = func(context.Context) (*qmi.SignalStrength, error) {
		return &qmi.SignalStrength{RSSI: -65}, nil
	}
	m.queryServingSystem = func(context.Context) (*qmi.ServingSystem, error) {
		return &qmi.ServingSystem{RegistrationState: qmi.RegStateRegistered, PSAttached: true}, nil
	}

	var checks atomic.Int32
	enoughChecks := make(chan struct{})
	m.queryPacketServiceState = func(context.Context) (qmi.ConnectionStatus, error) {
		// Re-saturate m.eventCh inside doStatusCheck so the next checkTimer.C
		// fires against a completely full eventCh.
		fillEventCh(m.eventCh, eventPacketStatusChanged)
		if checks.Add(1) == 3 {
			close(enoughChecks)
		}
		return qmi.StatusConnected, nil
	}

	fillEventCh(m.eventCh, eventPacketStatusChanged)
	m.ctx, m.cancel = context.WithCancel(context.Background())
	m.wg.Add(1)
	go m.eventLoop()

	select {
	case <-enoughChecks:
	case <-time.After(2 * time.Second):
		t.Fatalf("eventLoop stalled with saturated eventCh (checks=%d, want >=3)", checks.Load())
	}

	assertStopPromptly(t, m, time.Second)
}

// TestDoStatusCheckCoalescesEventStartWhenEventChFull verifies the critical
// invariant that saturating m.eventCh when doStatusCheck transitions to
// StateDisconnected neither self-deadlocks nor drops eventStart — reconnect
// (doConnect) is still triggered via coalescing for both connection-lost and
// IP-consistency-mismatch paths.
func TestDoStatusCheckCoalescesEventStartWhenEventChFull(t *testing.T) {
	t.Run("connection_lost", func(t *testing.T) {
		client, _ := newClosableEventQueueTestClient(t, 1)

		cfg := normalizeConfig(Config{
			Device:        ModemDevice{NetInterface: "wwan0"},
			AutoReconnect: true,
			Timeouts: TimeoutConfig{
				StatusCheck: 200 * time.Millisecond,
				Stop:        200 * time.Millisecond,
			},
			HealthPolicy: HealthPolicy{
				FullCheckInterval:     10 * time.Millisecond,
				IndicationDebounce:    50 * time.Millisecond,
				IPConsistencyInterval: time.Hour,
			},
		})
		m := New(cfg, NewNopLogger())
		m.client = client
		m.coreReady = true
		m.state = StateConnected
		m.desiredConnection = true
		m.netcfgOps = netcfgOps{
			flushAddresses: func(string) error { return nil },
			flushRoutes:    func(string) error { return nil },
			bringDown:      func(string) error { return nil },
		}
		m.querySignalStrength = func(context.Context) (*qmi.SignalStrength, error) {
			return nil, nil
		}
		m.queryServingSystem = func(context.Context) (*qmi.ServingSystem, error) {
			return nil, nil
		}

		dialTriggered := make(chan struct{}, 1)
		m.defaultDataGuard = func() bool {
			select {
			case dialTriggered <- struct{}{}:
			default:
			}
			// Return false so doConnect cleanly aborts after proving eventStart ran.
			return false
		}

		m.queryPacketServiceState = func(context.Context) (qmi.ConnectionStatus, error) {
			// Saturate m.eventCh right before doStatusCheck transitions to
			// StateDisconnected and enqueues eventStart.
			fillEventCh(m.eventCh, eventPacketStatusChanged)
			return qmi.StatusDisconnected, nil
		}

		m.ctx, m.cancel = context.WithCancel(context.Background())
		m.wg.Add(1)
		go m.eventLoop()

		select {
		case <-dialTriggered:
		case <-time.After(2 * time.Second):
			t.Fatal("eventStart was lost or deadlocked after connection-lost status check with full eventCh")
		}

		assertStopPromptly(t, m, time.Second)
	})

	t.Run("ip_mismatch", func(t *testing.T) {
		client, _ := newClosableEventQueueTestClient(t, 1)
		serveUIMReadinessTestRequests(t, client, func(req *qmi.Packet) (*qmi.Packet, error) {
			switch req.MessageID {
			case qmi.WDSGetRuntimeSettings:
				return &qmi.Packet{
					TLVs: []qmi.TLV{
						{Type: 0x02, Value: []byte{0, 0, 0, 0}},
						// 10.0.0.2 in little-endian byte order expected by parseRuntimeSettings.
						{Type: qmi.TLVWDSIPv4Address, Value: []byte{2, 0, 0, 10}},
					},
				}, nil
			default:
				return &qmi.Packet{
					TLVs: []qmi.TLV{{Type: 0x02, Value: []byte{0, 0, 0, 0}}},
				}, nil
			}
		})

		wds := &qmi.WDSService{}
		setUnexportedField(t, reflect.ValueOf(wds).Elem().FieldByName("client"), reflect.ValueOf(client))
		setUnexportedField(t, reflect.ValueOf(wds).Elem().FieldByName("clientID"), reflect.ValueOf(uint8(1)))

		cfg := normalizeConfig(Config{
			Device:        ModemDevice{NetInterface: "wwan0"},
			AutoReconnect: true,
			Timeouts: TimeoutConfig{
				StatusCheck: 200 * time.Millisecond,
				Stop:        200 * time.Millisecond,
			},
			HealthPolicy: HealthPolicy{
				FullCheckInterval:     10 * time.Millisecond,
				IndicationDebounce:    50 * time.Millisecond,
				IPConsistencyInterval: time.Millisecond,
			},
		})
		m := New(cfg, NewNopLogger())
		m.client = client
		m.wds = wds
		m.coreReady = true
		m.state = StateConnected
		m.desiredConnection = true
		m.handleV4 = 0x1234
		m.settings = &qmi.RuntimeSettings{IPv4Address: net.ParseIP("10.0.0.1")}
		m.netcfgOps = netcfgOps{
			flushAddresses: func(string) error { return nil },
			flushRoutes:    func(string) error { return nil },
			bringDown:      func(string) error { return nil },
		}
		m.querySignalStrength = func(context.Context) (*qmi.SignalStrength, error) {
			return nil, nil
		}
		m.queryServingSystem = func(context.Context) (*qmi.ServingSystem, error) {
			return nil, nil
		}

		dialTriggered := make(chan struct{}, 1)
		m.defaultDataGuard = func() bool {
			select {
			case dialTriggered <- struct{}{}:
			default:
			}
			return false
		}

		m.queryPacketServiceState = func(context.Context) (qmi.ConnectionStatus, error) {
			// Saturate m.eventCh right before verifyIPConsistency fails,
			// disconnects, and enqueues eventStart.
			fillEventCh(m.eventCh, eventPacketStatusChanged)
			return qmi.StatusConnected, nil
		}

		m.ctx, m.cancel = context.WithCancel(context.Background())
		m.wg.Add(1)
		go m.eventLoop()

		select {
		case <-dialTriggered:
		case <-time.After(2 * time.Second):
			t.Fatal("eventStart was lost or deadlocked after IP mismatch status check with full eventCh")
		}

		assertStopPromptly(t, m, time.Second)
	})
}

// TestIndicationHandlerFloodWithFullEventChStopsPromptly reproduces the
// shutdown hang where indicationHandler fills m.eventCh while eventLoop is
// occupied (or has exited on ctx.Done()) and verifies Manager.Stop() never
// hangs on m.wg.Wait().
func TestIndicationHandlerFloodWithFullEventChStopsPromptly(t *testing.T) {
	client, indCh := newClosableEventQueueTestClient(t, 128)

	cfg := normalizeConfig(Config{
		Device: ModemDevice{NetInterface: "wwan0"},
		Timeouts: TimeoutConfig{
			StatusCheck: 5 * time.Second,
			Stop:        200 * time.Millisecond,
		},
		HealthPolicy: HealthPolicy{
			FullCheckInterval:     time.Hour,
			IndicationDebounce:    50 * time.Millisecond,
			IPConsistencyInterval: time.Hour,
		},
	})
	m := New(cfg, NewNopLogger())
	m.client = client
	m.coreReady = true
	m.state = StateConnected
	m.netcfgOps = netcfgOps{
		flushAddresses: func(string) error { return nil },
		flushRoutes:    func(string) error { return nil },
		bringDown:      func(string) error { return nil },
	}

	// Block eventLoop inside doStatusCheck until Stop() cancels ctx so
	// indicationHandler must handle a completely saturated m.eventCh.
	inStatusCheck := make(chan struct{})
	m.queryPacketServiceState = func(ctx context.Context) (qmi.ConnectionStatus, error) {
		select {
		case <-inStatusCheck:
		default:
			close(inStatusCheck)
		}
		<-ctx.Done()
		return qmi.StatusDisconnected, ctx.Err()
	}

	m.ctx, m.cancel = context.WithCancel(context.Background())
	m.wg.Add(2)
	go m.eventLoop()
	go m.indicationHandler()

	// Trigger doStatusCheck inside eventLoop and wait until it is occupied.
	m.enqueueEvent(eventCheckTargeted)
	select {
	case <-inStatusCheck:
	case <-time.After(time.Second):
		t.Fatal("eventLoop did not enter doStatusCheck")
	}

	// Flood far more than cap(m.eventCh)=16 indications while eventLoop is
	// busy. Every send into indCh must be drained by indicationHandler without
	// blocking on the full m.eventCh.
	const floodCount = 64
	floodDone := make(chan struct{})
	go func() {
		defer close(floodDone)
		for i := 0; i < floodCount; i++ {
			evtType := qmi.EventPacketServiceStatusChanged
			if i%2 == 1 {
				evtType = qmi.EventServingSystemChanged
			}
			indCh <- qmi.Event{Type: evtType}
		}
	}()

	select {
	case <-floodDone:
	case <-time.After(time.Second):
		t.Fatal("indication producer blocked while flooding saturated eventCh")
	}

	// Give indicationHandler a brief moment to drain the buffered burst into
	// the already-full m.eventCh / pendingEvents coalescing bitmask.
	deadline := time.Now().Add(time.Second)
	for len(indCh) > 0 && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	if remaining := len(indCh); remaining != 0 {
		t.Fatalf("indicationHandler stalled with %d unread indications while eventCh was full", remaining)
	}

	assertStopPromptly(t, m, time.Second)
}

// TestRedialIfDataPlaneGenerationChangedCoalescesEventStartWhenEventChFull
// verifies that data_plane.go's topology-change redial neither blocks on a
// full m.eventCh nor drops eventStart after disconnecting.
func TestRedialIfDataPlaneGenerationChangedCoalescesEventStartWhenEventChFull(t *testing.T) {
	client, _ := newClosableEventQueueTestClient(t, 1)
	serveUIMReadinessTestRequests(t, client, func(req *qmi.Packet) (*qmi.Packet, error) {
		return &qmi.Packet{
			TLVs: []qmi.TLV{{Type: 0x02, Value: []byte{0, 0, 0, 0}}},
		}, nil
	})
	wda := &qmi.WDAService{}
	setUnexportedField(t, reflect.ValueOf(wda).Elem().FieldByName("client"), reflect.ValueOf(client))
	setUnexportedField(t, reflect.ValueOf(wda).Elem().FieldByName("clientID"), reflect.ValueOf(uint8(1)))

	m := newCoexistTestManager(t, "qmimux0", 1)
	m.client = client
	m.wda = wda
	m.getDataFormatFn = func(context.Context) (*qmi.DataFormat, error) {
		got := dataFormatTargetForMux(1)
		return &got, nil
	}
	m.dataPlaneOps = dataPlaneOps{
		discoverQMAPTopology: func(string) (netcfg.QMAPTopology, error) {
			return netcfg.QMAPTopology{MasterInterface: "wwp0s20u1i4", MuxInterfaces: map[uint8]string{}}, nil
		},
		enableRawIP: func(string) error { return nil },
		addQMAPMux:  func(string, uint8) (string, error) { return "qmimux0", nil },
	}
	m.netcfgOps = netcfgOps{
		flushAddresses: func(string) error { return nil },
		flushRoutes:    func(string) error { return nil },
		bringDown:      func(string) error { return nil },
	}

	m.dataPlane.snapshot = DataPlaneSnapshot{Generation: 1, Mode: DataPlaneModeNative, DefaultInterface: "wwp0s20u1i4"}
	m.mu.Lock()
	m.coreReady = true
	m.state = StateConnected
	m.desiredConnection = true
	m.connectedDataPlaneGeneration = 1
	m.mu.Unlock()

	// Saturate m.eventCh completely before ConvergeDataPlane triggers redial.
	fillEventCh(m.eventCh, eventPacketStatusChanged)

	converged := make(chan error, 1)
	go func() {
		_, err := m.ConvergeDataPlane(context.Background(), DataPlaneSpec{Mode: DataPlaneModeQMAP, DefaultMuxID: 1})
		converged <- err
	}()
	select {
	case err := <-converged:
		if err != nil {
			t.Fatalf("ConvergeDataPlane() error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("ConvergeDataPlane() deadlocked on full eventCh")
	}

	dialTriggered := make(chan struct{}, 1)
	m.defaultDataGuard = func() bool {
		select {
		case dialTriggered <- struct{}{}:
		default:
		}
		return false
	}

	m.ctx, m.cancel = context.WithCancel(context.Background())
	m.wg.Add(1)
	go m.eventLoop()

	select {
	case <-dialTriggered:
	case <-time.After(time.Second):
		t.Fatal("coalesced eventStart from redialIfDataPlaneGenerationChanged was lost")
	}

	assertStopPromptly(t, m, time.Second)
}

// TestEnqueueEventCoalescingPriorityAndNoStarvationUnderStorm verifies under
// -race that a continuous concurrent storm of indication events into a full
// m.eventCh neither starves events already buffered in m.eventCh nor drops
// eventStart, and Stop() completes cleanly.
func TestEnqueueEventCoalescingPriorityAndNoStarvationUnderStorm(t *testing.T) {
	client, _ := newClosableEventQueueTestClient(t, 1)

	cfg := normalizeConfig(Config{
		Device: ModemDevice{NetInterface: "wwan0"},
		Timeouts: TimeoutConfig{
			StatusCheck: 200 * time.Millisecond,
			Stop:        200 * time.Millisecond,
		},
		HealthPolicy: HealthPolicy{
			FullCheckInterval:     time.Hour,
			IndicationDebounce:    time.Hour,
			IPConsistencyInterval: time.Hour,
		},
	})
	m := New(cfg, NewNopLogger())
	m.client = client
	m.coreReady = true
	m.state = StateConnected
	m.desiredConnection = true
	m.netcfgOps = netcfgOps{
		flushAddresses: func(string) error { return nil },
		flushRoutes:    func(string) error { return nil },
		bringDown:      func(string) error { return nil },
	}

	// Pre-fill 15 slots with indication events and put a sentinel eventCheckFull
	// in slot 16 so m.eventCh is completely full.
	for i := 0; i < cap(m.eventCh)-1; i++ {
		m.eventCh <- eventPacketStatusChanged
	}
	m.eventCh <- eventCheckFull

	dialTriggered := make(chan struct{}, 1)
	checkDrained := make(chan struct{}, 1)
	m.defaultDataGuard = func() bool {
		// Called under m.mu before the StateConnected check in doConnectLockedContext.
		select {
		case dialTriggered <- struct{}{}:
		default:
		}
		return false
	}
	m.querySignalStrength = func(context.Context) (*qmi.SignalStrength, error) {
		return nil, nil
	}
	m.queryServingSystem = func(context.Context) (*qmi.ServingSystem, error) {
		return nil, nil
	}
	m.queryPacketServiceState = func(context.Context) (qmi.ConnectionStatus, error) {
		select {
		case checkDrained <- struct{}{}:
		default:
		}
		return qmi.StatusConnected, nil
	}

	// Coalesce eventStart into pendingEvents while m.eventCh is full.
	accepted, _ := m.enqueueEvent(eventStart)
	if !accepted {
		t.Fatal("enqueueEvent(eventStart) = false, want true")
	}

	m.ctx, m.cancel = context.WithCancel(context.Background())
	m.wg.Add(1)
	go m.eventLoop()

	// Hammer enqueueEvent concurrently from multiple goroutines.
	stopStorm := make(chan struct{})
	var stormWG sync.WaitGroup
	for g := 0; g < 4; g++ {
		stormWG.Add(1)
		go func(id int) {
			defer stormWG.Done()
			for {
				select {
				case <-stopStorm:
					return
				default:
					if id%2 == 0 {
						m.enqueueEvent(eventPacketStatusChanged)
					} else {
						m.enqueueEvent(eventServingSystemChanged)
					}
				}
			}
		}(g)
	}

	select {
	case <-dialTriggered:
	case <-time.After(2 * time.Second):
		close(stopStorm)
		stormWG.Wait()
		t.Fatal("coalesced eventStart was starved or lost under indication storm")
	}

	select {
	case <-checkDrained:
	case <-time.After(2 * time.Second):
		close(stopStorm)
		stormWG.Wait()
		t.Fatal("sentinel event in m.eventCh was starved by continuous overflow indications")
	}

	// Stop() must complete promptly even while storm goroutines are still hammering.
	assertStopPromptly(t, m, time.Second)

	close(stopStorm)
	stormWG.Wait()
}

// TestEnqueueEventAfterShutdownNeverBlocksAndDrops verifies that once ctx is
// cancelled or Manager enters StateStopping, enqueueEvent and
// enqueueModemResetEvent return immediately without blocking even on a full
// m.eventCh and without mutating pendingEvents.
func TestEnqueueEventAfterShutdownNeverBlocksAndDrops(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	m := &Manager{
		log:                   NewNopLogger(),
		events:                NewEventEmitter(),
		eventCh:               make(chan internalEvent, 1),
		ctx:                   ctx,
		cancel:                cancel,
		modemResetDedupWindow: defaultModemResetDedupWindow,
	}
	m.eventCh <- eventPacketStatusChanged

	cancel()

	if accepted, _ := m.enqueueEvent(eventStart); accepted {
		t.Fatal("enqueueEvent(eventStart) after ctx cancel = true, want false")
	}
	if accepted, _ := m.enqueueEvent(eventPacketStatusChanged); accepted {
		t.Fatal("enqueueEvent(eventPacketStatusChanged) after ctx cancel = true, want false")
	}
	m.enqueueModemResetEvent("after_cancel")

	m.eventQueueMu.Lock()
	pending := m.pendingEvents
	m.eventQueueMu.Unlock()
	if pending != 0 {
		t.Fatalf("pendingEvents = %#x after shutdown, want 0", pending)
	}

	// Also verify StateStopping alone (without ctx) rejects enqueues non-blockingly.
	m2 := &Manager{
		log:     NewNopLogger(),
		events:  NewEventEmitter(),
		eventCh: make(chan internalEvent, 1),
		state:   StateStopping,
	}
	m2.eventCh <- eventPacketStatusChanged
	if accepted, _ := m2.enqueueEvent(eventStart); accepted {
		t.Fatal("enqueueEvent(eventStart) in StateStopping = true, want false")
	}
}

// TestEnqueueModemResetEventCoalescesWhenEventChFull verifies that
// enqueueModemResetEvent coalesces into pendingEvents when m.eventCh is full
// and runs modem-reset recovery without blocking or dropping the reset signal.
func TestEnqueueModemResetEventCoalescesWhenEventChFull(t *testing.T) {
	cfg := normalizeConfig(Config{
		Device: ModemDevice{NetInterface: "wwan0"},
		Timeouts: TimeoutConfig{
			StatusCheck: 200 * time.Millisecond,
			Stop:        200 * time.Millisecond,
		},
		HealthPolicy: HealthPolicy{
			FullCheckInterval:     time.Hour,
			IndicationDebounce:    time.Hour,
			IPConsistencyInterval: time.Hour,
		},
	})
	m := New(cfg, NewNopLogger())
	m.coreReady = true
	m.state = StateDisconnected
	m.modemResetQuietWindow = time.Millisecond
	m.netcfgOps = netcfgOps{
		flushAddresses: func(string) error { return nil },
		flushRoutes:    func(string) error { return nil },
		bringDown:      func(string) error { return nil },
	}

	recoveryStarted := make(chan struct{}, 1)
	m.openClientAndAllocateServicesHook = func(context.Context) error {
		select {
		case recoveryStarted <- struct{}{}:
		default:
		}
		return nil
	}
	m.checkSIMHook = func() error { return nil }
	m.getICCIDStrictHook = func(context.Context) (string, error) { return "89860012345678901234", nil }

	fillEventCh(m.eventCh, eventPacketStatusChanged)
	m.enqueueModemResetEvent("saturated_test")

	m.ctx, m.cancel = context.WithCancel(context.Background())
	m.wg.Add(1)
	go m.eventLoop()

	select {
	case <-recoveryStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("coalesced eventModemReset was lost when eventCh was full")
	}

	assertStopPromptly(t, m, time.Second)
}

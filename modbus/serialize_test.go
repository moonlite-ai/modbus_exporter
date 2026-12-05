// Copyright 2026 Moonlite AI
// Licensed under the Apache License, Version 2.0 (the "License").
//
// Fragile-device mode: some Modbus gateways (e.g. Vertiv DCD Active rear-door
// coolers) wedge when more than one request is in flight at once. With
// workarounds.serializePerTarget set, concurrent scrapes of the same target
// must be serialized so the device only ever sees one conversation at a time.
//
// The test drives a minimal, genuinely-concurrent Modbus TCP responder (one
// goroutine per connection) that records the peak number of simultaneously
// in-flight requests. A shared mock that serialized internally (as mbserver
// does) could not tell a working lock from a missing one.
package modbus_test

import (
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RichiH/modbus_exporter/config"
	"github.com/RichiH/modbus_exporter/modbus"
)

type fakeDoor struct {
	ln       net.Listener
	inflight int32
	peak     int32
}

func newFakeDoor(t *testing.T) *fakeDoor {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	d := &fakeDoor{ln: ln}
	go d.serve()
	return d
}

func (d *fakeDoor) addr() string { return d.ln.Addr().String() }
func (d *fakeDoor) close()       { d.ln.Close() }

func (d *fakeDoor) serve() {
	for {
		conn, err := d.ln.Accept()
		if err != nil {
			return
		}
		go d.handle(conn)
	}
}

// handle answers Modbus-TCP read requests with zeroed data, tracking how many
// requests are in flight at once across all connections.
func (d *fakeDoor) handle(conn net.Conn) {
	defer conn.Close()
	buf := make([]byte, 260)
	for {
		n, err := conn.Read(buf)
		if err != nil {
			return
		}
		if n < 12 { // MBAP header (7) + read PDU (5)
			continue
		}
		cur := atomic.AddInt32(&d.inflight, 1)
		for {
			old := atomic.LoadInt32(&d.peak)
			if cur <= old || atomic.CompareAndSwapInt32(&d.peak, old, cur) {
				break
			}
		}
		time.Sleep(30 * time.Millisecond) // widen the overlap window
		atomic.AddInt32(&d.inflight, -1)

		txid0, txid1, unit, fn := buf[0], buf[1], buf[6], buf[7]
		qty := int(buf[10])<<8 | int(buf[11])
		if qty < 1 {
			qty = 1
		}
		bc := 2 * qty
		length := 3 + bc // unit + func + bytecount + data
		resp := []byte{txid0, txid1, 0, 0, byte(length >> 8), byte(length), unit, fn, byte(bc)}
		resp = append(resp, make([]byte, bc)...)
		if _, err := conn.Write(resp); err != nil {
			return
		}
	}
}

func cfgWith(serialize bool) config.Config {
	return config.Config{Modules: []config.Module{{
		Name:        "m",
		Protocol:    "tcp/ip",
		Workarounds: config.Workarounds{SerializePerTarget: serialize},
		Metrics: []config.MetricDef{
			{Name: "a", Help: "a", Address: 4100, DataType: config.ModbusUInt16, MetricType: config.MetricTypeGauge},
			{Name: "b", Help: "b", Address: 4101, DataType: config.ModbusUInt16, MetricType: config.MetricTypeGauge},
		},
	}}}
}

func peakConcurrency(t *testing.T, serialize bool) int32 {
	t.Helper()
	d := newFakeDoor(t)
	defer d.close()
	e := modbus.NewExporter(cfgWith(serialize))
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := e.Scrape(d.addr(), 1, "m"); err != nil {
				t.Errorf("scrape: %v", err)
			}
		}()
	}
	wg.Wait()
	return atomic.LoadInt32(&d.peak)
}

func TestSerializePerTarget(t *testing.T) {
	if p := peakConcurrency(t, true); p != 1 {
		t.Errorf("serializePerTarget=true: peak concurrency = %d, want 1", p)
	}
}

func TestConcurrentWithoutSerialize(t *testing.T) {
	// Control: without the workaround the same device is hit in parallel — the
	// condition that wedges the real gateway, and what the lock prevents.
	if p := peakConcurrency(t, false); p < 2 {
		t.Errorf("serializePerTarget=false: peak concurrency = %d, want >= 2", p)
	}
}

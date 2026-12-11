//go:build js && wasm

// Command wasm exposes the simulator to the browser demo. It registers one
// global function, raftkeep(method, argJSON) -> resultJSON, and then waits.
package main

import (
	"encoding/json"
	"fmt"
	"syscall/js"

	"github.com/vincentwesley/raftkeep/sim"
)

var demo *sim.Demo

type reply struct {
	OK    bool        `json:"ok"`
	Error string      `json:"error,omitempty"`
	Data  interface{} `json:"data,omitempty"`
}

func call(method string, arg []byte) (interface{}, error) {
	if method == "new" {
		var a struct {
			Seed  int64 `json:"seed"`
			Nodes int   `json:"nodes"`
		}
		if err := json.Unmarshal(arg, &a); err != nil {
			return nil, err
		}
		demo = sim.NewDemo(a.Seed, a.Nodes)
		return demo.State(), nil
	}
	if demo == nil {
		return nil, fmt.Errorf("call new first")
	}
	switch method {
	case "step":
		var ms int64
		if err := json.Unmarshal(arg, &ms); err != nil {
			return nil, err
		}
		demo.Step(ms)
		return demo.State(), nil
	case "state":
		return demo.State(), nil
	case "act":
		var a sim.Action
		if err := json.Unmarshal(arg, &a); err != nil {
			return nil, err
		}
		return demo.Act(a)
	case "check":
		return demo.Check(), nil
	}
	return nil, fmt.Errorf("unknown method %q", method)
}

func main() {
	js.Global().Set("raftkeep", js.FuncOf(func(this js.Value, args []js.Value) (out interface{}) {
		defer func() {
			if r := recover(); r != nil {
				b, _ := json.Marshal(reply{Error: fmt.Sprint("internal error: ", r)})
				out = string(b)
			}
		}()
		if len(args) < 1 {
			return `{"ok":false,"error":"no method"}`
		}
		arg := "null"
		if len(args) > 1 {
			arg = args[1].String()
		}
		data, err := call(args[0].String(), []byte(arg))
		r := reply{OK: err == nil, Data: data}
		if err != nil {
			r.Error = err.Error()
		}
		b, _ := json.Marshal(r)
		return string(b)
	}))
	js.Global().Call("dispatchEvent", js.Global().Get("Event").New("raftkeep-ready"))
	select {}
}

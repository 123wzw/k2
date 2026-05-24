package service

import (
	"encoding/json"
	"fmt"
	"sync"

	lua "github.com/yuin/gopher-lua"
)

type RuleAction string

const (
	ActionForward  RuleAction = "forward"
	ActionDatabase RuleAction = "database"
	ActionBoth     RuleAction = "both"
)

type RuleResult struct {
	Action      RuleAction
	TargetTopic string
}

type LuaEngine struct {
	state *lua.LState
	mu    sync.RWMutex
}

func NewLuaEngine(script string) (*LuaEngine, error) {
	le := &LuaEngine{}
	if err := le.loadScript(script); err != nil {
		return nil, err
	}
	return le, nil
}

func (le *LuaEngine) loadScript(script string) error {
	L := lua.NewState()

	registerJSONModule(L)

	fullScript := script + `
		local json = require("json")
	`

	if err := L.DoString(fullScript); err != nil {
		L.Close()
		return fmt.Errorf("failed to load rule script: %w", err)
	}

	le.mu.Lock()
	if le.state != nil {
		le.state.Close()
	}
	le.state = L
	le.mu.Unlock()

	return nil
}

func (le *LuaEngine) Reload(script string) error {
	return le.loadScript(script)
}

func (le *LuaEngine) Execute(topic string, payload []byte) (*RuleResult, error) {
	le.mu.RLock()
	defer le.mu.RUnlock()

	fn := le.state.GetGlobal("decide")
	if fn.Type() != lua.LTFunction {
		return nil, fmt.Errorf("decide function not found in script")
	}

	luaTopic := lua.LString(topic)
	luaPayload := lua.LString(string(payload))

	err := le.state.CallByParam(lua.P{
		Fn:      fn,
		NRet:    2,
		Protect: true,
	}, luaTopic, luaPayload)

	if err != nil {
		return nil, fmt.Errorf("failed to execute decide function: %w", err)
	}

	actionStr := le.state.ToString(-2)
	targetTopic := le.state.ToString(-1)

	le.state.Pop(2)

	action := RuleAction(actionStr)
	switch action {
	case ActionForward, ActionDatabase, ActionBoth:
	default:
		action = ActionForward
	}

	return &RuleResult{
		Action:      action,
		TargetTopic: targetTopic,
	}, nil
}

func (le *LuaEngine) Close() {
	le.mu.Lock()
	defer le.mu.Unlock()
	if le.state != nil {
		le.state.Close()
		le.state = nil
	}
}

func registerJSONModule(L *lua.LState) {
	jsonMod := L.NewTable()
	L.SetField(jsonMod, "decode", L.NewFunction(luaJSONDecode))
	L.SetField(jsonMod, "encode", L.NewFunction(luaJSONEncode))
	L.SetGlobal("json", jsonMod)
}

func luaJSONDecode(L *lua.LState) int {
	str := L.CheckString(1)

	var data interface{}
	err := json.Unmarshal([]byte(str), &data)
	if err != nil {
		L.Push(lua.LNil)
		L.Push(lua.LString(err.Error()))
		return 2
	}

	L.Push(goToLuaValue(L, data))
	return 1
}

func luaJSONEncode(L *lua.LState) int {
	val := L.CheckAny(1)
	data := luaToGoValue(val)

	jsonBytes, err := json.Marshal(data)
	if err != nil {
		L.Push(lua.LNil)
		L.Push(lua.LString(err.Error()))
		return 2
	}

	L.Push(lua.LString(string(jsonBytes)))
	return 1
}

func goToLuaValue(L *lua.LState, data interface{}) lua.LValue {
	switch v := data.(type) {
	case nil:
		return lua.LNil
	case bool:
		return lua.LBool(v)
	case float64:
		return lua.LNumber(v)
	case string:
		return lua.LString(v)
	case []interface{}:
		tbl := L.NewTable()
		for i, item := range v {
			tbl.RawSetInt(i+1, goToLuaValue(L, item))
		}
		return tbl
	case map[string]interface{}:
		tbl := L.NewTable()
		for key, item := range v {
			tbl.RawSetString(key, goToLuaValue(L, item))
		}
		return tbl
	default:
		return lua.LNil
	}
}

func luaToGoValue(val lua.LValue) interface{} {
	switch v := val.(type) {
	case *lua.LNilType:
		return nil
	case lua.LBool:
		return bool(v)
	case lua.LNumber:
		return float64(v)
	case lua.LString:
		return string(v)
	case *lua.LTable:
		result := make(map[string]interface{})
		isArray := true
		maxKey := 0
		v.ForEach(func(key, value lua.LValue) {
			if num, ok := key.(lua.LNumber); ok && float64(num) == float64(int(num)) {
				if int(num) > maxKey {
					maxKey = int(num)
				}
			} else {
				isArray = false
			}
		})

		if isArray && maxKey > 0 {
			arr := make([]interface{}, maxKey)
			v.ForEach(func(key, value lua.LValue) {
				if num, ok := key.(lua.LNumber); ok {
					idx := int(num) - 1
					if idx >= 0 && idx < maxKey {
						arr[idx] = luaToGoValue(value)
					}
				}
			})
			return arr
		}

		v.ForEach(func(key, value lua.LValue) {
			result[key.String()] = luaToGoValue(value)
		})
		return result
	default:
		return nil
	}
}

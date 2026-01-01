package connection

import (
	"github.com/tidwall/redcon"
)

func GetContext(conn redcon.Conn) (int, bool) {
	ctx := conn.Context()
	if ctx == nil {
		return 0, false
	}
	ct, ok := ctx.(map[string]interface{})
	if !ok {
		return 0, false
	}
	d, ok := ct["db"].(int)
	if !ok {
		// Try uint32 as seen in service.go
		if d32, ok := ct["db"].(uint32); ok {
			return int(d32), true
		}
	}
	return d, ok
}

func SetContext(conn redcon.Conn, index int) {
	ctx := conn.Context()
	if ctx == nil {
		v := map[string]interface{}{"db": index}
		conn.SetContext(v)
	} else {
		ct, ok := ctx.(map[string]interface{})
		if ok {
			ct["db"] = index
			conn.SetContext(ct)
		}
	}
}

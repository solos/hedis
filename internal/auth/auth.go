package auth

import (
	"os"

	"github.com/tidwall/redcon"
)

var DefaultPassword = ""
var NeedAuth = false

func Init() {
	DefaultPassword = os.Getenv("HEDIS_PASSWORD")
	if DefaultPassword != "" {
		NeedAuth = true
	}
}

func Auth(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 2 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	authed := false
	password := string(cmd.Args[1])
	if password == DefaultPassword {
		authed = true
	}

	if !authed {
		conn.WriteError("Wrong password")
		return

	}

	ctx := conn.Context()
	ct, ok := ctx.(map[string]interface{})
	if !ok {
		v := map[string]interface{}{"authed": authed}
		conn.SetContext(v)
	} else {
		ct["authed"] = authed
		conn.SetContext(ct)
	}
	conn.WriteString("OK")

}

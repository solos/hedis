package auth

import (
	"crypto/subtle"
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

func IsAuthed(conn redcon.Conn) bool {
	if !NeedAuth {
		return true
	}
	ct, ok := conn.Context().(map[string]interface{})
	if !ok {
		return false
	}
	authed, _ := ct["authed"].(bool)
	return authed
}

func setAuthed(conn redcon.Conn, authed bool) {
	ct, ok := conn.Context().(map[string]interface{})
	if !ok {
		conn.SetContext(map[string]interface{}{"authed": authed})
		return
	}
	ct["authed"] = authed
	conn.SetContext(ct)
}

func HandleAuth(conn redcon.Conn, args []string) {
	if len(args) != 2 {
		conn.WriteError("ERR wrong number of arguments for '" + args[0] + "' command")
		return
	}
	if subtle.ConstantTimeCompare([]byte(args[1]), []byte(DefaultPassword)) == 1 {
		setAuthed(conn, true)
		conn.WriteString("OK")
		return
	}
	conn.WriteError("ERR invalid password")
}

func Auth(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 2 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	password := string(cmd.Args[1])
	if subtle.ConstantTimeCompare([]byte(password), []byte(DefaultPassword)) != 1 {
		conn.WriteError("ERR invalid password")
		return
	}
	setAuthed(conn, true)
	conn.WriteString("OK")
}

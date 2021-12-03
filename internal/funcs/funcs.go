package funcs

import (
	"strconv"
	"strings"
	"sync"

	"github.com/templexxx/tsc"
	"github.com/tidwall/redcon"
)

func getIndexes(args [][]byte) ([]uint64, error) {
	indexes := []uint64{}
	for i := range args {
		arg := strings.TrimSpace(string(args[i]))
		if arg == "" {
			continue
		}
		number, err := strconv.ParseUint(arg, 10, 64)
		if err != nil {
			//conn.WriteError("ERR wrong type of arguments for setbits '" + arg + "' command")
			return indexes, err
		}
		indexes = append(indexes, number)
	}
	return indexes, nil
}

func getValues(args [][]byte) ([]uint64, error) {
	values := []uint64{}
	for i := range args {
		arg := strings.TrimSpace(string(args[i]))
		if arg == "" {
			continue
		}
		number, err := strconv.ParseUint(arg, 10, 64)
		if err != nil {
			//conn.WriteError("ERR wrong type of arguments for setbits '" + arg + "' command")
			return values, err
		}
		values = append(values, number)
	}
	return values, nil
}

func getStringValues(args [][]byte) ([]string, error) {
	values := []string{}
	for i := range args {
		arg := string(args[i])
		if arg == "" {
			continue
		}
		values = append(values, arg)
	}
	return values, nil
}

func SelectDB(conn redcon.Conn, cmd redcon.Command) {
	if len(cmd.Args) != 2 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	index := string(cmd.Args[1])
	db, err := strconv.Atoi(index)
	if err != nil {
		conn.WriteError("ERR wrong arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	if db > 256 {
		conn.WriteError("ERR wrong index of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}
	ctx := conn.Context()
	ct, ok := ctx.(map[string]interface{})
	if !ok {
		v := map[string]interface{}{"db": uint32(db)}
		conn.SetContext(v)
		conn.WriteString("OK")
	} else {
		ct["db"] = uint32(db)
		conn.SetContext(ct)
		conn.WriteString("OK")
	}
}

func Set(conn redcon.Conn, cmd redcon.Command, m *sync.Map, em *sync.Map) {
	if len(cmd.Args) < 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])
	value := string(cmd.Args[2])
	if len(cmd.Args) == 5 {
		expire := string(cmd.Args[4]) // expire time seconds
		expireTs, err := strconv.ParseInt(expire, 10, 64)
		if err != nil {
			conn.WriteError("ERR wrong expire time  argument for '" + string(cmd.Args[0]) + "' command")
			return
		}
		ts := tsc.UnixNano()
		expireTo := ts + expireTs*1000000000
		em.Store(key, expireTo)
	}
	m.Store(key, value)
	conn.WriteString("OK")
}

func Get(conn redcon.Conn, cmd redcon.Command, m *sync.Map, em *sync.Map) {
	if len(cmd.Args) != 2 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}

	key := string(cmd.Args[1])
	expireTime, ok := em.Load(key)
	if ok {
		ts := tsc.UnixNano()
		expireTs, ok := expireTime.(int64)
		if ok {
			if ts > expireTs {
				//todo delete
				em.Delete(key)
				m.Delete(key)
				conn.WriteNull()
				return
			}
		}

	}

	val, ok := m.Load(key)
	if !ok {
		conn.WriteNull()
	} else {
		v, _ := val.(string)
		conn.WriteBulk([]byte(v))
	}
}

func Del(conn redcon.Conn, cmd redcon.Command, m *sync.Map) {

	/*
		if len(cmd.Args) != 2 {
			conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
			return
		}
		mu.Lock()
		_, ok := items[string(cmd.Args[1])]
		delete(items, string(cmd.Args[1]))
		mu.Unlock()
		if !ok {
			conn.WriteInt(0)
		} else {
			conn.WriteInt(1)
		}
	*/
}

func Subscribe(conn redcon.Conn, cmd redcon.Command, ps *redcon.PubSub) {
	if len(cmd.Args) < 2 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}
	command := strings.ToLower(string(cmd.Args[0]))
	for i := 1; i < len(cmd.Args); i++ {
		if command == "psubscribe" {
			ps.Psubscribe(conn, string(cmd.Args[i]))
		} else {
			ps.Subscribe(conn, string(cmd.Args[i]))
		}
	}
}

func Publish(conn redcon.Conn, cmd redcon.Command, ps *redcon.PubSub) {

	if len(cmd.Args) != 3 {
		conn.WriteError("ERR wrong number of arguments for '" + string(cmd.Args[0]) + "' command")
		return
	}
	conn.WriteInt(ps.Publish(string(cmd.Args[1]), string(cmd.Args[2])))

}

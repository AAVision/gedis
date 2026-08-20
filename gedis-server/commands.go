package main

import (
	"bufio"
	"fmt"
	"strconv"
	"time"
)

// commandHandler executes a single command against store, writing its RESP
// reply to w. args excludes the command name itself.
type commandHandler func(store *Store, w *bufio.Writer, args []string)

var commandHandlers = map[string]commandHandler{
	"PING":    handlePing,
	"SET":     handleSet,
	"GET":     handleGet,
	"SETEX":   handleSetEx,
	"DEL":     handleDel,
	"EXPIRE":  handleExpire,
	"TTL":     handleTTL,
	"KEYS":    handleKeys,
	"FLUSHDB": handleFlushDB,
}

func handlePing(store *Store, w *bufio.Writer, args []string) {
	writeSimpleString(w, "PONG")
}

func handleSet(store *Store, w *bufio.Writer, args []string) {
	if len(args) < 2 {
		writeError(w, "ERR wrong number of arguments")
		return
	}
	store.Set(args[0], args[1])
	writeSimpleString(w, "OK")
}

func handleGet(store *Store, w *bufio.Writer, args []string) {
	if len(args) != 1 {
		writeError(w, "ERR wrong number of arguments")
		return
	}
	if value, exists := store.Get(args[0]); exists {
		writeBulkString(w, fmt.Sprintf("%v", value))
	} else {
		writeNull(w)
	}
}

func handleSetEx(store *Store, w *bufio.Writer, args []string) {
	if len(args) != 3 {
		writeError(w, "ERR wrong number of arguments")
		return
	}
	secs, err := strconv.Atoi(args[1])
	if err != nil || secs <= 0 {
		writeError(w, "ERR invalid expire time")
		return
	}
	store.SetEx(args[0], args[2], time.Duration(secs)*time.Second)
	writeSimpleString(w, "OK")
}

func handleDel(store *Store, w *bufio.Writer, args []string) {
	if len(args) < 1 {
		writeError(w, "ERR wrong number of arguments")
		return
	}
	count := store.Del(args...)
	writeInteger(w, int64(count))
}

func handleExpire(store *Store, w *bufio.Writer, args []string) {
	if len(args) != 2 {
		writeError(w, "ERR wrong number of arguments")
		return
	}
	secs, err := strconv.Atoi(args[1])
	if err != nil || secs <= 0 {
		writeError(w, "ERR invalid expire time")
		return
	}
	if store.Expire(args[0], time.Duration(secs)*time.Second) {
		writeInteger(w, 1)
	} else {
		writeInteger(w, 0)
	}
}

func handleTTL(store *Store, w *bufio.Writer, args []string) {
	if len(args) != 1 {
		writeError(w, "ERR wrong number of arguments")
		return
	}
	ttl := store.TTL(args[0])
	writeInteger(w, int64(ttl.Seconds()))
}

func handleKeys(store *Store, w *bufio.Writer, args []string) {
	if len(args) != 0 {
		writeError(w, "ERR wrong number of arguments")
		return
	}
	writeArray(w, store.Keys())
}

func handleFlushDB(store *Store, w *bufio.Writer, args []string) {
	if len(args) != 0 {
		writeError(w, "ERR wrong number of arguments")
		return
	}
	store.FlushDB()
	writeSimpleString(w, "OK")
}

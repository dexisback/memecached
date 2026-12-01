// request helpers which will be used in mcrouter:
package router

import "strconv"

// format a raw memcached text GET request
func buildGetRequest(key string) []byte {
	buf := make([]byte, 0, len(key)+8)
	buf = append(buf, "get "...)
	buf = append(buf, key...)
	buf = append(buf, "\r\n"...)
	return buf
}

// for simplicity, flags = 0 and exptime = 0. if router needs to, they have the options of parameters
func buildSetRequest(key string, value []byte) []byte {
	return buildStorageRequest("set", key, value, 0, 0, 0)
}

func buildStorageRequest(op, key string, value []byte, flags uint32, exptime int64, leaseToken uint64) []byte {
	buf := make([]byte, 0, len(key)+len(value)+32)
	buf = append(buf, op...)
	buf = append(buf, ' ')
	buf = append(buf, key...)
	buf = append(buf, ' ')
	buf = strconv.AppendUint(buf, uint64(flags), 10)
	buf = append(buf, ' ')
	buf = strconv.AppendInt(buf, exptime, 10)
	buf = append(buf, ' ')
	buf = strconv.AppendInt(buf, int64(len(value)), 10)
	if leaseToken != 0 {
		buf = append(buf, ' ')
		buf = strconv.AppendUint(buf, leaseToken, 10)
	}
	buf = append(buf, "\r\n"...)
	buf = append(buf, value...)
	buf = append(buf, "\r\n"...)
	return buf
}

func buildNumericRequest(op, key string, delta uint64) []byte {
	buf := make([]byte, 0, len(key)+32)
	buf = append(buf, op...)
	buf = append(buf, ' ')
	buf = append(buf, key...)
	buf = append(buf, ' ')
	buf = strconv.AppendUint(buf, delta, 10)
	return append(buf, "\r\n"...)
}

func buildTouchRequest(key string, exptime int64) []byte {
	buf := []byte("touch ")
	buf = append(buf, key...)
	buf = append(buf, ' ')
	buf = strconv.AppendInt(buf, exptime, 10)
	return append(buf, "\r\n"...)
}

func buildCASRequest(key string, value []byte, flags uint32, exptime int64, token uint64) []byte {
	buf := []byte("cas ")
	buf = append(buf, key...)
	buf = append(buf, ' ')
	buf = strconv.AppendUint(buf, uint64(flags), 10)
	buf = append(buf, ' ')
	buf = strconv.AppendInt(buf, exptime, 10)
	buf = append(buf, ' ')
	buf = strconv.AppendUint(buf, token, 10)
	buf = append(buf, ' ')
	buf = strconv.AppendInt(buf, int64(len(value)), 10)
	buf = append(buf, "\r\n"...)
	return append(buf, append(value, "\r\n"...)...)
}

func buildDeleteRequest(key string) []byte {
	buf := make([]byte, 0, len(key)+10)
	buf = append(buf, "delete "...)
	buf = append(buf, key...)
	buf = append(buf, "\r\n"...)
	return buf
}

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
	buf := make([]byte, 0, len(key)+len(value)+32)
	buf = append(buf, "set "...)
	buf = append(buf, key...)
	buf = append(buf, " 0 0 "...)
	buf = strconv.AppendInt(buf, int64(len(value)), 10)
	buf = append(buf, "\r\n"...)
	buf = append(buf, value...)
	buf = append(buf, "\r\n"...)
	return buf
}

func buildDeleteRequest(key string) []byte {
	buf := make([]byte, 0, len(key)+10)
	buf = append(buf, "delete "...)
	buf = append(buf, key...)
	buf = append(buf, "\r\n"...)
	return buf
}

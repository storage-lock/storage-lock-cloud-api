package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestDefaultListenAddrIsLoopback 锁住默认监听地址：这个服务对外暴露锁数据，
// 鉴权只有租户 HMAC key，默认绑全网卡等于一次部署事故。
func TestDefaultListenAddrIsLoopback(t *testing.T) {
	assert.True(t, isLoopbackListen(defaultListenAddr),
		"defaultListenAddr 必须是回环地址，当前为 %q", defaultListenAddr)
	assert.Equal(t, "127.0.0.1:8080", defaultListenAddr)
}

// TestIsLoopbackListen 覆盖各类监听地址写法。
func TestIsLoopbackListen(t *testing.T) {
	cases := []struct {
		addr string
		want bool
	}{
		{"127.0.0.1:8080", true},
		{"127.0.0.2:80", true},
		{"localhost:8080", true},
		{"LOCALHOST:8080", true},
		{"[::1]:8080", true},
		{":8080", false},      // 空 host = 全网卡
		{"0.0.0.0:8080", false},
		{"[::]:8080", false},
		{"192.168.1.83:8080", false},
		{"8080", false},       // 无法解析，按非回环处理（宁可多警告）
	}
	for _, c := range cases {
		assert.Equal(t, c.want, isLoopbackListen(c.addr), "addr=%q", c.addr)
	}
}

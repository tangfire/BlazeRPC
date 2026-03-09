package xclient

import (
	"errors"
	"hash/crc32"
	"sort"
	"strconv"
	"sync"
)

type ConsistentHashDiscovery struct {
	mu       sync.RWMutex
	keys     []uint32          // 哈希环上的节点哈希值
	hashMap  map[uint32]string // 哈希值 -> 地址
	replicas int               // 虚拟节点倍数
}

func NewConsistentHashDiscovery(replicas int) *ConsistentHashDiscovery {
	return &ConsistentHashDiscovery{
		replicas: replicas,
		hashMap:  make(map[uint32]string),
	}
}

func (d *ConsistentHashDiscovery) Update(servers []string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.keys = nil
	d.hashMap = make(map[uint32]string)
	for _, addr := range servers {
		for i := 0; i < d.replicas; i++ {
			hash := crc32.ChecksumIEEE([]byte(strconv.Itoa(i) + addr))
			d.keys = append(d.keys, hash)
			d.hashMap[hash] = addr
		}
	}
	sort.Slice(d.keys, func(i, j int) bool { return d.keys[i] < d.keys[j] })
	return nil
}

func (d *ConsistentHashDiscovery) Get(key string) (string, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if len(d.keys) == 0 {
		return "", errors.New("no servers")
	}
	hash := crc32.ChecksumIEEE([]byte(key))
	idx := sort.Search(len(d.keys), func(i int) bool { return d.keys[i] >= hash })
	if idx == len(d.keys) {
		idx = 0
	}
	return d.hashMap[d.keys[idx]], nil
}

// 实现 Discovery 接口的其他方法（Refresh/GetAll等可忽略）
func (d *ConsistentHashDiscovery) Refresh() error { return nil }
func (d *ConsistentHashDiscovery) GetAll() ([]string, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	// 返回唯一地址列表
	set := make(map[string]struct{})
	for _, addr := range d.hashMap {
		set[addr] = struct{}{}
	}
	addrs := make([]string, 0, len(set))
	for addr := range set {
		addrs = append(addrs, addr)
	}
	return addrs, nil
}

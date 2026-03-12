package xclient

import (
	"errors"
	"math"
	"math/rand"
	"sync"
	"time"
)

type SelectMode int

const (
	RandomSelect     SelectMode = iota // select randomly
	RoundRobinSelect                   // select using Robbin algorithm
)

type Discovery interface {
	Refresh() error                      // 从注册中心更新服务列表
	Update(servers []string) error       // 手动更新服务列表
	Get(mode SelectMode) (string, error) // 根据负载均衡策略，选择一个服务实例
	GetAll() ([]string, error)           // 返回所有的服务实例
}

// MultiServerDiscovery MultiServersDiscovery is a discovery for multi servers without a registry center
// user provides the server addresses explicitly instead
type MultiServerDiscovery struct {
	r       *rand.Rand   // generate random number
	mu      sync.RWMutex // protect following
	servers []string     // 服务端地址列表（如 ["127.0.0.1:9999", "192.168.1.1:9999"]）
	index   int          // record the selected position for robin algorithm
}

func NewMultiServerDiscovery(servers []string) *MultiServerDiscovery {
	d := &MultiServerDiscovery{
		servers: servers,
		r:       rand.New(rand.NewSource(time.Now().UnixNano())),
	}
	d.index = d.r.Intn(math.MaxInt32 - 1)
	return d
}

var _ Discovery = (*MultiServerDiscovery)(nil)

// Refresh doesn't make sense for MultiServersDiscovery, so ignore it
func (d *MultiServerDiscovery) Refresh() error {
	return nil
}

// Update the servers of discovery dynamically if needed
func (d *MultiServerDiscovery) Update(servers []string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.servers = servers
	return nil
}

// Get a server according to mode
func (d *MultiServerDiscovery) Get(mode SelectMode) (string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	n := len(d.servers)
	if n == 0 {
		return "", errors.New("rpc discovery: no available servers")
	}
	switch mode {
	case RandomSelect:
		return d.servers[d.r.Intn(n)], nil
	case RoundRobinSelect:
		s := d.servers[d.index%n]
		d.index = (d.index + 1) % n
		return s, nil
	default:
		return "", errors.New("rpc discovery: not supported select mode")
	}

}

// GetAll returns all servers in discovery
func (d *MultiServerDiscovery) GetAll() ([]string, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	// return a copy of d.servers
	servers := make([]string, len(d.servers), len(d.servers))
	copy(servers, d.servers)
	return servers, nil
}

type WeightedServer struct {
	Addr   string
	Weight int
}

type WeightedRoundRobinDiscovery struct {
	mu      sync.RWMutex
	servers []WeightedServer
	current int
}

func NewWeightedRoundRobinDiscovery(servers []WeightedServer) *WeightedRoundRobinDiscovery {
	return &WeightedRoundRobinDiscovery{
		servers: servers,
	}
}

func (d *WeightedRoundRobinDiscovery) Refresh() error { return nil }
func (d *WeightedRoundRobinDiscovery) Update(servers []string) error {
	// 简单转换，权重默认为1
	d.mu.Lock()
	defer d.mu.Unlock()
	d.servers = make([]WeightedServer, len(servers))
	for i, s := range servers {
		d.servers[i] = WeightedServer{Addr: s, Weight: 1}
	}
	return nil
}

func (d *WeightedRoundRobinDiscovery) Get(mode SelectMode) (string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.servers) == 0 {
		return "", errors.New("no available servers")
	}
	// 简单加权轮询（平滑加权轮询略）
	total := 0
	for _, s := range d.servers {
		total += s.Weight
	}
	d.current = (d.current + 1) % total
	cur := 0
	for _, s := range d.servers {
		if d.current < cur+s.Weight {
			return s.Addr, nil
		}
		cur += s.Weight
	}
	return d.servers[0].Addr, nil // fallback
}

func (d *WeightedRoundRobinDiscovery) GetAll() ([]string, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	addrs := make([]string, len(d.servers))
	for i, s := range d.servers {
		addrs[i] = s.Addr
	}
	return addrs, nil
}

type P2CDiscovery struct {
	mu       sync.RWMutex
	servers  []string
	inflight map[string]int32 // 当前正在处理的请求数（近似负载）
}

func NewP2CDiscovery(servers []string) *P2CDiscovery {
	d := &P2CDiscovery{
		servers:  servers,
		inflight: make(map[string]int32),
	}
	return d
}

func (d *P2CDiscovery) Update(servers []string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.servers = servers
	// 新节点加入时，inflight 默认为0
	for _, s := range servers {
		if _, ok := d.inflight[s]; !ok {
			d.inflight[s] = 0
		}
	}
	return nil
}

// 外部调用时增加/减少负载
func (d *P2CDiscovery) IncInflight(addr string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.inflight[addr]; ok {
		d.inflight[addr]++
	}
}

// 外部调用者在发起请求前调用 IncInflight
// 在请求完成后调用 DecInflight
// 通过 DecInflight的递减确保计数器不会为负数
func (d *P2CDiscovery) DecInflight(addr string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.inflight[addr]; ok {
		if d.inflight[addr] > 0 {
			d.inflight[addr]--
		}
	}
}

func (d *P2CDiscovery) Get(mode SelectMode) (string, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if len(d.servers) < 2 {
		if len(d.servers) == 1 {
			return d.servers[0], nil
		}
		return "", errors.New("no servers")
	}
	// 随机选两个不同节点
	idx1 := rand.Intn(len(d.servers))
	idx2 := rand.Intn(len(d.servers))
	for idx2 == idx1 {
		idx2 = rand.Intn(len(d.servers))
	}
	s1, s2 := d.servers[idx1], d.servers[idx2]
	// 选负载小的
	if d.inflight[s1] < d.inflight[s2] {
		return s1, nil
	}
	return s2, nil
}

// 实现其他 Discovery 接口
func (d *P2CDiscovery) Refresh() error { return nil }
func (d *P2CDiscovery) GetAll() ([]string, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return append([]string{}, d.servers...), nil
}

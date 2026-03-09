package xclient

import (
	"context"
	"sync"
	"time"

	"go.etcd.io/etcd/client/v3"
)

type EtcdDiscovery struct {
	*MultiServerDiscovery
	etcdCli    *clientv3.Client
	serviceKey string
	ctx        context.Context
	cancel     context.CancelFunc
	mu         sync.RWMutex
}

func NewEtcdDiscovery(etcdEndpoints []string, serviceKey string, timeout time.Duration) (*EtcdDiscovery, error) {
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   etcdEndpoints,
		DialTimeout: timeout,
	})
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	d := &EtcdDiscovery{
		MultiServerDiscovery: NewMultiServerDiscovery(make([]string, 0)),
		etcdCli:              cli,
		serviceKey:           serviceKey,
		ctx:                  ctx,
		cancel:               cancel,
	}
	// 初始获取并监听
	if err := d.refresh(); err != nil {
		return nil, err
	}
	go d.watch()
	return d, nil
}

func (d *EtcdDiscovery) refresh() error {
	resp, err := d.etcdCli.Get(d.ctx, d.serviceKey, clientv3.WithPrefix())
	if err != nil {
		return err
	}
	servers := make([]string, 0, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		servers = append(servers, string(kv.Value))
	}
	d.mu.Lock()
	d.servers = servers
	d.mu.Unlock()
	return nil
}

func (d *EtcdDiscovery) watch() {
	rch := d.etcdCli.Watch(d.ctx, d.serviceKey, clientv3.WithPrefix())
	for wresp := range rch {
		for _, ev := range wresp.Events {
			switch ev.Type {
			case clientv3.EventTypePut:
				addr := string(ev.Kv.Value)
				d.mu.Lock()
				// 简单去重
				found := false
				for _, s := range d.servers {
					if s == addr {
						found = true
						break
					}
				}
				if !found {
					d.servers = append(d.servers, addr)
				}
				d.mu.Unlock()
			case clientv3.EventTypeDelete:
				addr := string(ev.Kv.Value)
				d.mu.Lock()
				for i, s := range d.servers {
					if s == addr {
						d.servers = append(d.servers[:i], d.servers[i+1:]...)
						break
					}
				}
				d.mu.Unlock()
			}
		}
	}
}

func (d *EtcdDiscovery) Refresh() error {
	return d.refresh()
}

func (d *EtcdDiscovery) Get(mode SelectMode) (string, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.MultiServerDiscovery.Get(mode)
}

func (d *EtcdDiscovery) GetAll() ([]string, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.MultiServerDiscovery.GetAll()
}

func (d *EtcdDiscovery) Close() error {
	d.cancel()
	return d.etcdCli.Close()
}

package config

import "testing"

func TestDistributedAdmissionDefaultsAndReuse(t *testing.T) {
	var c Config
	d := c.DistributedAdmissionSettings()
	if d.Enabled || d.KeyPrefix != "rc:da:" || d.TimeoutMS != 50 || d.LeaseTTLMS != 30000 ||
		d.HeartbeatIntervalMS != 10000 || d.FailOpen != nil {
		t.Fatalf("unexpected defaults: %+v", d)
	}
	c.Routing.DistributedAdmission.Enabled = true
	if err := c.validateDistributedAdmission(); err == nil {
		t.Fatal("missing Redis address was accepted")
	}
	c.Cache.L2.Driver, c.Cache.L2.RedisAddr, c.Cache.L2.RedisPassword, c.Cache.L2.RedisDB = "redis", "redis:6379", "fixture", 4
	d = c.DistributedAdmissionSettings()
	if err := c.validateDistributedAdmission(); err != nil || d.RedisAddr != "redis:6379" || d.RedisPassword != "fixture" || *d.RedisDB != 4 {
		t.Fatalf("Redis L2 settings not reused: %+v err=%v", d, err)
	}
	c.Routing.DistributedAdmission.HeartbeatIntervalMS = 15000
	if err := c.validateDistributedAdmission(); err == nil {
		t.Fatal("heartbeat at half the TTL was accepted")
	}
}

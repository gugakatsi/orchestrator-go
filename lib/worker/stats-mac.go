package worker

import (
	"log"
	"time"

	"github.com/shirou/gopsutil/v4/cpu"
	"github.com/shirou/gopsutil/v4/disk"
	"github.com/shirou/gopsutil/v4/load"
	"github.com/shirou/gopsutil/v4/mem"
)

type MacStats struct {
	MemStats  *mem.VirtualMemoryStat
	DiskStats *disk.UsageStat
	CpuStats  []float64
	LoadStats *load.AvgStat
	TaskCount int
}

func GetMacStats() *MacStats {
	return &MacStats{
		MemStats:  GetMacMemoryInfo(),
		DiskStats: GetMacDiskInfo(),
		CpuStats:  GetMacCpuStats(),
		LoadStats: GetMacLoadAvg(),
		TaskCount: 0,
	}
}

func GetMacMemoryInfo() *mem.VirtualMemoryStat {
	stats, err := mem.VirtualMemory()
	if err != nil {
		log.Printf("Error reading Mac memory information: %v", err)
		return &mem.VirtualMemoryStat{}
	}

	return stats
}

func GetMacDiskInfo() *disk.UsageStat {
	stats, err := disk.Usage("/")
	if err != nil {
		log.Printf("Error reading Mac disk information: %v", err)
		return &disk.UsageStat{}
	}

	return stats
}

func GetMacCpuStats() []float64 {
	stats, err := cpu.Percent(time.Second, false)
	if err != nil {
		log.Printf("Error reading Mac CPU information: %v", err)
		return []float64{}
	}

	return stats
}

func GetMacLoadAvg() *load.AvgStat {
	stats, err := load.Avg()
	if err != nil {
		log.Printf("Error reading Mac load average: %v", err)
		return &load.AvgStat{}
	}

	return stats
}

func (s *MacStats) CpuUsage() float64 {
	if len(s.CpuStats) == 0 {
		return 0
	}

	return s.CpuStats[0]
}

func (s *MacStats) MemToTotalKb() uint64 {
	if s == nil || s.MemStats == nil {
		return 0
	}

	return s.MemStats.Total / 1024
}

func (s *MacStats) MemAvKb() uint64 {
	if s == nil || s.MemStats == nil {
		return 0
	}

	return s.MemStats.Available / 1024
}

func (s *MacStats) MemUsedKb() uint64 {
	if s == nil || s.MemStats == nil {
		return 0
	}

	return s.MemStats.Used / 1024
}

func (s *MacStats) MemUsedPercent() float64 {
	if s == nil || s.MemStats == nil {
		return 0
	}

	return s.MemStats.UsedPercent
}

func (s *MacStats) DiskTotal() uint64 {
	if s == nil || s.DiskStats == nil {
		return 0
	}
	return s.DiskStats.Total
}

func (s *MacStats) DiskFree() uint64 {
	if s == nil || s.DiskStats == nil {
		return 0
	}
	return s.DiskStats.Free
}

func (s *MacStats) DiskUsed() uint64 {
	if s == nil || s.DiskStats == nil {
		return 0
	}
	return s.DiskStats.Used
}

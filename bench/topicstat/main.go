// Command topicstat prints how many records a topic holds, how many bytes its
// log uses on the brokers and how many partitions miss a replica, as JSON.
// With a group it also prints the broker that coordinates it. The
// benchmarks use it to measure every client in the same way.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	if len(os.Args) != 3 && len(os.Args) != 4 {
		fmt.Fprintln(os.Stderr, "usage: topicstat <brokers> <topic> [group]")
		os.Exit(2)
	}
	if err := run(os.Args[1], os.Args[2], os.Args[3:]); err != nil {
		fmt.Fprintln(os.Stderr, "topicstat:", err)
		os.Exit(1)
	}
}

func run(brokers, topic string, groups []string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(brokers, ",")...))
	if err != nil {
		return err
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)

	ends, err := adm.ListEndOffsets(ctx, topic)
	if err = errors.Join(err, ends.Error()); err != nil {
		return err
	}
	var stat struct {
		Records int64 `json:"records"`
		Bytes   int64 `json:"bytes"` // one replica of each partition
		// Partitions with fewer in-sync replicas than replicas.
		UnderReplicated int `json:"under_replicated"`
		// Broker that coordinates the group given as an argument.
		Coordinator int32 `json:"coordinator,omitempty"`
	}
	for _, group := range groups {
		found := adm.FindGroupCoordinators(ctx, group)
		if err := found.Error(); err != nil {
			return err
		}
		stat.Coordinator = found[group].NodeID
	}
	topics, err := adm.ListTopics(ctx, topic)
	if err != nil {
		return err
	}
	for _, p := range topics[topic].Partitions {
		if len(p.ISR) < len(p.Replicas) {
			stat.UnderReplicated++
		}
	}
	partitions := make([]int32, 0, len(ends[topic]))
	ends.Each(func(o kadm.ListedOffset) {
		stat.Records += o.Offset
		partitions = append(partitions, o.Partition)
	})
	var set kadm.TopicsSet
	set.Add(topic, partitions...)
	dirs, err := adm.DescribeAllLogDirs(ctx, set)
	if err != nil {
		return err
	}
	largest := make(map[int32]int64)
	dirs.Each(func(d kadm.DescribedLogDir) {
		err = errors.Join(err, d.Err)
		for p, info := range d.Topics[topic] {
			largest[p] = max(largest[p], info.Size)
		}
	})
	if err != nil {
		return err
	}
	if len(largest) != len(partitions) {
		return fmt.Errorf("sizes known for %d of %d partitions", len(largest), len(partitions))
	}
	for _, size := range largest {
		stat.Bytes += size
	}
	return json.NewEncoder(os.Stdout).Encode(stat)
}

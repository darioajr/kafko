// Command topicstat prints how many records a topic holds and how many bytes
// its log uses on the brokers, as JSON. The benchmark uses it to measure the
// compressed size in the same way for every client.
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
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "usage: topicstat <brokers> <topic>")
		os.Exit(2)
	}
	if err := run(os.Args[1], os.Args[2]); err != nil {
		fmt.Fprintln(os.Stderr, "topicstat:", err)
		os.Exit(1)
	}
}

func run(brokers, topic string) error {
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

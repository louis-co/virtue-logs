package main

import (
	"strings"
	"testing"
)

func TestSkipExistingFlags(t *testing.T) {
	const remote = "-remoteWrite.url=http://127.0.0.1:9000"
	args := []string{remote, "-fileCollector.glob=*.log", "-kubernetesCollector", "-kubernetesCollector.offline"}
	for i, name := range []string{"fileCollector", "kubernetesCollector"} {
		skip, tail := "-"+name+".skipExisting", "-"+name+".startAtEnd"
		o := parse(t, append(args, skip)...)
		_, inputs, err := o.configuration()
		if err != nil || len(inputs) != 2 || !inputs[i].SkipExisting || inputs[1-i].SkipExisting || inputs[i].StartAtEnd {
			t.Fatalf("%s was not isolated to its collector: %v", skip, err)
		}
		o = parse(t, append(args, skip, tail)...)
		if _, _, err := o.configuration(); err == nil || !strings.Contains(err.Error(), name+".skipExisting") {
			t.Fatalf("expected conflict for %s and %s, got %v", skip, tail, err)
		}
	}
}

package zorm

import (
	"fmt"
	"testing"
)

type pooledReferenceRow struct{ ID int }

func TestModelReset_ReleasesRetainedReferences(t *testing.T) {
	for _, capacity := range []int{0, 4, maxPooledSliceCap, maxPooledSliceCap + 1} {
		for _, used := range []int{0, capacity} {
			for _, release := range []bool{false, true} {
				t.Run(fmt.Sprintf("capacity=%d/used=%d/release=%t", capacity, used, release), func(t *testing.T) {
					m := Acquire[pooledReferenceRow]()
					m.args = make([]any, capacity)
					m.columns = make([]string, capacity)
					m.wheres = make([]string, capacity)
					payload := make([]byte, 1024)
					for i := 0; i < capacity; i++ {
						m.args[i] = payload
						m.columns[i] = "retained projection"
						m.wheres[i] = "retained condition"
					}
					m.args = m.args[:used]
					m.columns = m.columns[:used]
					m.wheres = m.wheres[:used]
					if release {
						m.Release()
					} else {
						defer m.Release()
						m.reset()
					}
					if len(m.args) != 0 || len(m.columns) != 0 || len(m.wheres) != 0 {
						t.Fatal("reset retained active query state")
					}
					if capacity > maxPooledSliceCap {
						if cap(m.args) != 0 || cap(m.columns) != 0 || cap(m.wheres) != 0 {
							t.Error("oversized buffers were retained")
						}
						return
					}
					if cap(m.args) != capacity || cap(m.columns) != capacity || cap(m.wheres) != capacity {
						t.Fatal("small buffer reuse changed")
					}
					for i, arg := range m.args[:cap(m.args)] {
						if arg != nil {
							t.Errorf("argument slot %d still retains caller data", i)
							break
						}
					}
					for _, buffer := range [][]string{m.columns[:cap(m.columns)], m.wheres[:cap(m.wheres)]} {
						for i, value := range buffer {
							if value != "" {
								t.Errorf("string slot %d still retains query text", i)
								break
							}
						}
					}
				})
			}
		}
	}
}

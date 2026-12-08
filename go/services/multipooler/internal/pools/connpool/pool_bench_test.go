// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package connpool

import (
	"context"
	"fmt"
	"testing"

	"github.com/multigres/multigres/go/services/multipooler/internal/connstate"
)

// BenchmarkPoolGetRecycle measures the cost of one Get + Recycle on a warm pool
// with no contention: the floor the pool adds to every pooled query.
func BenchmarkPoolGetRecycle(b *testing.B) {
	pool := newTestPool(8)
	defer pool.Close()
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		conn, err := pool.Get(ctx)
		if err != nil {
			b.Fatal(err)
		}
		conn.Recycle()
	}
}

// BenchmarkPoolGetRecycleParallel measures Get + Recycle when more goroutines
// than connections compete for the pool, so callers queue on the waitlist.
func BenchmarkPoolGetRecycleParallel(b *testing.B) {
	for _, capacity := range []int64{4, 16, 64} {
		b.Run(fmt.Sprintf("capacity=%d", capacity), func(b *testing.B) {
			pool := newTestPool(capacity)
			defer pool.Close()
			ctx := context.Background()
			b.ReportAllocs()
			b.SetParallelism(16)
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					conn, err := pool.Get(ctx)
					if err != nil {
						b.Error(err)
						return
					}
					conn.Recycle()
				}
			})
		})
	}
}

// BenchmarkPoolGetWithSettings measures checkout when the caller asks for
// session settings, the path taken by clients that SET variables.
func BenchmarkPoolGetWithSettings(b *testing.B) {
	pool := newTestPool(8)
	defer pool.Close()
	ctx := context.Background()
	settings := connstate.NewSettings(map[string]string{"timezone": "UTC"}, 1)
	b.ReportAllocs()
	for b.Loop() {
		conn, err := pool.GetWithSettings(ctx, settings)
		if err != nil {
			b.Fatal(err)
		}
		if err := conn.Conn.ApplySettings(ctx, settings); err != nil {
			b.Fatal(err)
		}
		conn.Recycle()
	}
}

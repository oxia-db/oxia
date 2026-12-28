// Copyright 2023-2026 The Oxia Authors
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

package planner

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oxia-db/oxia/common/proto"
	"github.com/oxia-db/oxia/oxiad/common/errs"
	"github.com/oxia-db/oxia/oxiad/coordinator/action"
	"github.com/oxia-db/oxia/oxiad/coordinator/scheduler/model"
	"github.com/oxia-db/oxia/oxiad/coordinator/scheduler/model/stats"
	"github.com/oxia-db/oxia/oxiad/coordinator/scheduler/planner/filter"
	"github.com/oxia-db/oxia/oxiad/coordinator/scheduler/planner/tier"
)

func TestNewGroupsTheTiersInPhases(t *testing.T) {
	p := defaultPlanner()

	require.Len(t, p.phases, 3)
	assert.Equal(t, model.Replace, p.phases[0].kind)
	assert.Len(t, p.phases[0].tiers, 3)
	assert.Equal(t, model.TransferLeader, p.phases[1].kind)
	assert.Len(t, p.phases[1].tiers, 2)
	assert.Equal(t, model.Split, p.phases[2].kind)
	assert.Len(t, p.phases[2].tiers, 1)
}

func TestPlannerPlanDrainsRemovedDataServer(t *testing.T) {
	s := cluster(3)
	removed(s, "r")
	addShard(s, "a", 1, "r", "n0")
	addShard(s, "a", 2, "n1", "n2")

	ops, blocked := defaultPlanner().Plan(s)

	assert.Empty(t, blocked)
	require.Len(t, ops, 1)
	assert.Equal(t, []string{"replace 1 r n1"}, describe(ops))
}

func TestPlannerPlanSettlesBalanced(t *testing.T) {
	for dataServers := 3; dataServers <= 6; dataServers++ {
		t.Run(fmt.Sprintf("dataServers=%d", dataServers), func(t *testing.T) {
			s := cluster(dataServers)
			// Every replica starts on the first data servers, and a removed one
			removed(s, "r")
			for i := range 12 {
				addShard(s, "a", int64(i), "n0", "n1", "r").Leader = "n0"
				addShard(s, "b", int64(100+i), "n0", "n1").Leader = "n0"
			}

			moves := 0
			for {
				ops, _ := defaultPlanner().Plan(s)
				if len(ops) == 0 {
					break
				}
				apply(s, ops[0])
				moves++
				require.Less(t, moves, 1000, "the plan doesn't settle")
			}

			l := tier.NewLoad(s)
			assert.Zero(t, l.GetTotalReplicas()["r"])
			for _, ns := range []string{"a", "b"} {
				assert.LessOrEqual(t, spread(s, l.GetReplicas(ns)), 1, ns)
			}
			assert.LessOrEqual(t, spread(s, l.GetTotalReplicas()), 1)
			for _, ns := range []string{"a", "b"} {
				assert.LessOrEqual(t, spread(s, l.GetLeaders(ns)), 1, ns)
			}
			assert.LessOrEqual(t, spread(s, l.GetTotalLeaders()), 1)
		})
	}
}

func TestPlannerPlanMovesOnAGapOfTwo(t *testing.T) {
	s := cluster(4)
	addShard(s, "a", 1, "n0", "n1")
	addShard(s, "a", 2, "n0", "n2")
	addShard(s, "a", 3, "n0", "n3")
	addShard(s, "a", 4, "n0", "n1")
	addShard(s, "a", 5, "n2", "n3")

	// n0 has 4 replicas, the others 2
	ops, _ := defaultPlanner().Plan(s)
	require.Len(t, ops, 1)
	assert.Equal(t, "n0", ops[0].(*action.ChangeEnsembleAction).From.GetInternal())

	// n0 has 3, a gap of 1
	apply(s, ops[0])
	ops, _ = defaultPlanner().Plan(s)
	assert.Empty(t, ops)
}

func TestPlannerPlanRespectsTheLimits(t *testing.T) {
	newDrain := func() *stats.ClusterStats {
		s := cluster(5)
		removed(s, "r")
		for i := range 4 {
			addShard(s, "a", int64(i), "r", "n0")
			addShard(s, "b", int64(10+i), "r", "n0")
		}
		return s
	}

	t.Run("one replica per data server", func(t *testing.T) {
		ops, _ := defaultPlanner().Plan(newDrain())
		assert.ElementsMatch(t, []string{"n1", "n2", "n3", "n4"}, targets(ops))
	})
	t.Run("one leader per data server", func(t *testing.T) {
		// n0 leads 4 shards, n1 none
		s := cluster(2)
		for i := range 4 {
			addShard(s, "a", int64(i), "n0", "n1").Leader = "n0"
		}
		ops, _ := defaultPlanner().Plan(s)
		assert.Equal(t, []string{"transfer 0 n1"}, describe(ops))
	})
	t.Run("one op per shard", func(t *testing.T) {
		s := cluster(4)
		removed(s, "r0")
		removed(s, "r1")
		addShard(s, "a", 1, "r0", "r1", "n0")
		ops, _ := defaultPlanner().Plan(s)
		assert.Len(t, ops, 1)
	})
}

func TestPlannerPlanTransfersTheLeadersOnceTheReplicasSettle(t *testing.T) {
	s := cluster(3)
	addShard(s, "a", 1, "n0", "n1").Leader = "n0"
	addShard(s, "a", 2, "n0", "n2").Leader = "n0"
	addShard(s, "a", 3, "n1", "n2").Leader = "n1"

	ops, _ := defaultPlanner().Plan(s)

	assert.Equal(t, []string{"transfer 2 n2"}, describe(ops))
}

// n0 and n1 share zone a, so no shard has both: n0 can't pass a leader to n1,
// and no transfer improves the leaders alone. n2 passes one to n1, and n0 one
// to n2.
func TestPlannerPlanPassesALeaderThroughAnotherZone(t *testing.T) {
	s := cluster(3)
	for name, zone := range map[string]string{"n0": "a", "n1": "a", "n2": "b"} {
		s.DataServers[name].Metadata = &proto.DataServerMetadata{Labels: map[string]string{"zone": zone}}
	}
	addShard(s, "a", 1, "n0", "n2").Leader = "n0"
	addShard(s, "a", 2, "n0", "n2").Leader = "n0"
	addShard(s, "a", 3, "n1", "n2").Leader = "n2"
	s.Namespaces["a"].AntiAffinities = []*proto.AntiAffinity{{Labels: []string{"zone"}, Mode: "strict"}}

	ops, _ := defaultPlanner().Plan(s)
	assert.Equal(t, []string{"transfer 3 n1", "transfer 1 n2"}, describe(ops))

	for _, op := range ops {
		apply(s, op)
	}
	ops, _ = defaultPlanner().Plan(s)
	assert.Empty(t, ops)
}

func TestPlannerPlanHoldsTheLeadersWhileTheReplicasMove(t *testing.T) {
	newCluster := func() *stats.ClusterStats {
		s := cluster(3)
		addShard(s, "a", 1, "n0", "n1").Leader = "n0"
		addShard(s, "a", 2, "n0", "n2").Leader = "n0"
		addShard(s, "a", 3, "n1", "n2").Leader = "n1"
		return s
	}
	transfers := func(ops []action.Action) int {
		count := 0
		for _, op := range ops {
			if _, ok := op.(*action.ElectionAction); ok {
				count++
			}
		}
		return count
	}

	t.Run("replace left", func(t *testing.T) {
		s := newCluster()
		removed(s, "r")
		addShard(s, "b", 4, "r", "n0")
		ops, _ := defaultPlanner().Plan(s)
		assert.Len(t, ops, 1)
		assert.Zero(t, transfers(ops))
	})
	t.Run("change pending", func(t *testing.T) {
		s := newCluster()
		addShard(s, "b", 4, "n1", "n2").Changing = true
		ops, _ := defaultPlanner().Plan(s)
		assert.Empty(t, ops)
	})
}

func TestPlannerPlanSplitsTheShardTheMostOverOnceTheLeadersSettle(t *testing.T) {
	s := splitCluster()

	ops, _ := defaultPlanner().Plan(s)

	assert.Equal(t, []string{"split a 2"}, describe(ops))
}

func TestPlannerPlanHoldsTheSplits(t *testing.T) {
	t.Run("leaders unbalanced", func(t *testing.T) {
		s := splitCluster()
		s.Namespaces["a"].Shards[3].Leader = "n0"
		ops, _ := defaultPlanner().Plan(s)
		require.Len(t, ops, 1)
		assert.IsType(t, &action.ElectionAction{}, ops[0])
	})
	t.Run("split in progress", func(t *testing.T) {
		s := splitCluster()
		addShard(s, "b", 9, "n0", "n1").Splitting = true
		ops, _ := defaultPlanner().Plan(s)
		assert.Empty(t, ops)
	})
	t.Run("not splittable", func(t *testing.T) {
		s := splitCluster()
		for _, shard := range s.Namespaces["a"].Shards {
			shard.Splittable = false
		}
		ops, _ := defaultPlanner().Plan(s)
		assert.Empty(t, ops)
	})
}

func TestPlannerPlanPrefersMovingAFollower(t *testing.T) {
	s := cluster(3)
	removed(s, "r0")
	removed(s, "r1")
	addShard(s, "a", 1, "r0", "r1", "n0").Leader = "r0"

	ops, _ := defaultPlanner().Plan(s)

	assert.Equal(t, []string{"replace 1 r1 n1"}, describe(ops))
}

func TestPlannerPlacePicksTheLeastLoaded(t *testing.T) {
	s := cluster(4)
	removed(s, "r")
	// n0 has a replica of a, n1 one of b: a goes to n1 before n0
	addShard(s, "a", 1, "n0", "r")
	addShard(s, "b", 2, "n1", "r")

	ensemble, err := defaultPlanner().Place(s, "a", 3, nil, nil)

	require.NoError(t, err)
	assert.Equal(t, []string{"n2", "n3", "n1"}, ensemble)
}

func TestPlannerPlaceKeepsTheAntiAffinities(t *testing.T) {
	s := cluster(4)
	for name, zone := range map[string]string{"n0": "z0", "n1": "z0", "n2": "z1", "n3": "z1"} {
		s.DataServers[name].Metadata = &proto.DataServerMetadata{Labels: map[string]string{"zone": zone}}
	}
	zones := []*proto.AntiAffinity{{Labels: []string{"zone"}}}

	ensemble, err := defaultPlanner().Place(s, "a", 2, zones, nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"n0", "n2"}, ensemble)

	_, err = defaultPlanner().Place(s, "a", 3, zones, nil)
	assert.ErrorIs(t, err, errs.ErrNotFound)
}

func TestPlannerPlaceOnlyPicksEligible(t *testing.T) {
	s := cluster(3)

	ensemble, err := defaultPlanner().Place(s, "a", 2, nil, func(node *stats.DataServerStats) bool { return node.Identity.GetInternal() != "n0" })

	require.NoError(t, err)
	assert.Equal(t, []string{"n1", "n2"}, ensemble)
}

// TestPlannerPlanGolden checks the plans of random clusters against the
// committed file that the Rust port is tested with, so that the file can't
// drift from what the planner does.
func TestPlannerPlanGolden(t *testing.T) {
	random := rand.New(rand.NewPCG(1, 2))
	var written bytes.Buffer
	written.WriteString(goldenHeader)
	for range 200 {
		c := randomGoldenCluster(random)
		c.setPlans()
		line, err := json.Marshal(c)
		require.NoError(t, err)
		written.Write(append(line, '\n'))
	}
	path := filepath.Join("testdata", "plan.golden")
	if *updateGolden {
		require.NoError(t, os.MkdirAll("testdata", 0o755))
		require.NoError(t, os.WriteFile(path, written.Bytes(), 0o600))
	}

	golden, err := os.ReadFile(path)

	require.NoError(t, err)
	assert.Equal(t, string(golden), written.String(), "%s is out of date, run this test with -update", path)
}

// Data servers join each zone: a plan moves a replica onto each of them.
func BenchmarkPlannerPlan(b *testing.B) {
	for _, size := range []struct {
		name                                     string
		zones, perZone, used, namespaces, shards int
	}{
		{"9-servers-99-shards", 3, 3, 2, 1, 99},
		{"51-servers-1000-shards", 3, 17, 12, 1, 1000},
		{"51-servers-10000-shards", 3, 17, 12, 1, 10000},
		{"51-servers-100000-shards", 3, 17, 12, 1, 100000},
		{"51-servers-10-namespaces-10000-shards", 3, 17, 12, 10, 10000},
		{"51-servers-100-namespaces-10000-shards", 3, 17, 12, 100, 10000},
	} {
		b.Run(size.name, func(b *testing.B) {
			s := zonedCluster(size.zones, size.perZone, size.used, size.namespaces, size.shards)
			p := defaultPlanner()
			for b.Loop() {
				p.Plan(s)
			}
		})
	}
}

// cluster returns a snapshot of count data servers, n0 to
// n<count-1>.
func cluster(count int) *stats.ClusterStats {
	s := &stats.ClusterStats{DataServers: make(map[string]*stats.DataServerStats), Namespaces: make(map[string]*stats.NamespaceStats)}
	for i := range count {
		name := fmt.Sprintf("n%d", i)
		s.DataServers[name] = &stats.DataServerStats{DataServer: &proto.DataServer{Identity: &proto.DataServerIdentity{Internal: name}}}
	}
	return s
}

func removed(s *stats.ClusterStats, name string) {
	s.DataServers[name] = &stats.DataServerStats{DataServer: &proto.DataServer{Identity: &proto.DataServerIdentity{Internal: name}},
		Removed: true}
}

func addShard(s *stats.ClusterStats, namespace string, id int64, ensemble ...string) *stats.ShardStats {
	ns, ok := s.Namespaces[namespace]
	if !ok {
		ns = &stats.NamespaceStats{Shards: make(map[int64]*stats.ShardStats)}
		s.Namespaces[namespace] = ns
	}
	shard := &stats.ShardStats{Ensemble: ensemble}
	ns.Shards[id] = shard
	return shard
}

// apply makes op on s, as if the election of a replace kept the leader, or
// moved it to the new member if it replaced the leader.
func apply(s *stats.ClusterStats, op action.Action) {
	shard := s.GetShard(op.GetShard())
	switch op := op.(type) {
	case *action.ElectionAction:
		shard.Leader = op.PreferredLeader
	case *action.ChangeEnsembleAction:
		from, to := op.From.GetInternal(), op.To.GetInternal()
		shard.Ensemble[slices.Index(shard.Ensemble, from)] = to
		if shard.Leader == from {
			shard.Leader = to
		}
	default:
	}
}

// describe names each action by its kind, its shard, and the data servers it
// moves from and to.
func describe(actions []action.Action) []string {
	var names []string
	for _, op := range actions {
		switch op := op.(type) {
		case *action.ElectionAction:
			names = append(names, fmt.Sprintf("transfer %d %s", op.Shard, op.PreferredLeader))
		case *action.SplitAction:
			names = append(names, fmt.Sprintf("split %s %d", op.Namespace, op.Shard))
		case *action.ChangeEnsembleAction:
			names = append(names, fmt.Sprintf("replace %d %s %s", op.Shard, op.From.GetInternal(), op.To.GetInternal()))
		default:
			names = append(names, fmt.Sprintf("%T", op))
		}
	}
	return names
}

func targets(ops []action.Action) []string {
	var to []string
	for _, op := range ops {
		to = append(to, op.(*action.ChangeEnsembleAction).To.GetInternal())
	}
	return to
}

// spread is the gap between the most and the least loaded data servers that
// aren't removed.
func spread(s *stats.ClusterStats, counts map[string]int) int {
	lowest, highest := math.MaxInt, 0
	for name, node := range s.DataServers {
		if !node.Removed {
			lowest = min(lowest, counts[name])
			highest = max(highest, counts[name])
		}
	}
	return highest - lowest
}

// splitCluster has the replicas and the leaders of namespace a balanced on n0
// to n2, and its splittable shards 1 and 2 over their thresholds, 2 the most.
func splitCluster() *stats.ClusterStats {
	s := cluster(3)
	for id, ensemble := range map[int64][]string{1: {"n0", "n1"}, 2: {"n1", "n2"}, 3: {"n2", "n0"}} {
		shard := addShard(s, "a", id, ensemble...)
		shard.Leader = ensemble[0]
		shard.Splittable = true
	}
	s.Namespaces["a"].Shards[1].Overshoot = 1.5
	s.Namespaces["a"].Shards[2].Overshoot = 3
	return s
}

func defaultPlanner() *planner {
	return New(filter.Defaults(), tier.Defaults()).(*planner)
}

// zonedCluster returns zones zones of perZone data servers each, z<zone>-<i>,
// and shards shards spread over namespaces namespaces, each with an
// anti-affinity on the zone: each shard has a replica in each zone, on one of
// its first used data servers, and the member of the first zone leads it. The
// other data servers are empty.
func zonedCluster(zones, perZone, used, namespaces, shards int) *stats.ClusterStats {
	s := &stats.ClusterStats{DataServers: make(map[string]*stats.DataServerStats),
		Namespaces: make(map[string]*stats.NamespaceStats)}
	name := func(zone, i int) string { return fmt.Sprintf("z%d-%02d", zone, i) }
	for zone := range zones {
		for i := range perZone {
			s.DataServers[name(zone, i)] = &stats.DataServerStats{DataServer: &proto.DataServer{
				Identity: &proto.DataServerIdentity{Internal: name(zone, i)},
				Metadata: &proto.DataServerMetadata{Labels: map[string]string{"zone": fmt.Sprint(zone)}}}}
		}
	}
	for n := range namespaces {
		s.Namespaces[fmt.Sprintf("ns-%03d", n)] = &stats.NamespaceStats{Shards: make(map[int64]*stats.ShardStats),
			AntiAffinities: []*proto.AntiAffinity{{Labels: []string{"zone"}, Mode: "strict"}}}
	}
	for id := range shards {
		ensemble := make([]string, 0, zones)
		for zone := range zones {
			ensemble = append(ensemble, name(zone, id%used))
		}
		ns := s.Namespaces[fmt.Sprintf("ns-%03d", id%namespaces)]
		ns.Shards[int64(id)] = &stats.ShardStats{Ensemble: ensemble, Leader: ensemble[0]}
	}
	return s
}

var updateGolden = flag.Bool("update", false, "write testdata/plan.golden from the planner")

const goldenHeader = `# The plans of random clusters, which the Rust port of the planner reads to check that it plans
# the same (crates/oxia-coordinator/oxia-coord-balancer). Written by TestPlannerPlanGolden:
#
#   go test ./oxiad/coordinator/scheduler/planner -run TestPlannerPlanGolden -update
#
# A line is a cluster, as JSON: its data servers in order, its namespaces ns-0, ns-1 and so on, whose shards
# have ids counted up from 0 and name the data servers by their index, the moves of each round until none is
# left, each planned on what the moves before it leave, and the ensembles of a new shard of ns-0 with 1, 2
# and 3 replicas, or null.

`

// goldenCluster is a cluster of the golden file, with its plans.
type goldenCluster struct {
	DataServers []goldenDataServer `json:"dataServers"`
	Namespaces  []goldenNamespace  `json:"namespaces"`
	Blocked     []string           `json:"blocked,omitempty"`
	Rounds      [][]string         `json:"rounds"`
	Ensembles   [][]string         `json:"ensembles"`
}

type goldenDataServer struct {
	Name    string `json:"name"`
	Zone    string `json:"zone,omitempty"`
	Removed bool   `json:"removed,omitempty"`
	Down    bool   `json:"down,omitempty"`
}

type goldenNamespace struct {
	// OnePerZone is an anti-affinity on the zone.
	OnePerZone bool          `json:"onePerZone,omitempty"`
	Shards     []goldenShard `json:"shards"`
}

type goldenShard struct {
	Ensemble     []int   `json:"ensemble"`
	Leader       *int    `json:"leader,omitempty"`
	Changing     bool    `json:"changing,omitempty"`
	Splitting    bool    `json:"splitting,omitempty"`
	Unsplittable bool    `json:"unsplittable,omitempty"`
	Overshoot    float64 `json:"overshoot,omitempty"`
}

// randomGoldenCluster returns a cluster without its plans: up to 3 zones of up
// to 4 data servers, and up to 3 namespaces of up to 12 shards. What holds a
// shard back, or a data server, is rare, and absent from most clusters, so
// that their rounds get to the transfers and the splits.
func randomGoldenCluster(random *rand.Rand) goldenCluster {
	oneIn := func(n int) bool { return random.IntN(n) == 0 }
	removes, downs, unlabeled, changes, splits := oneIn(2), oneIn(4), oneIn(8), oneIn(8), oneIn(8)
	c := goldenCluster{}
	zones := 1 + random.IntN(3)
	for zone := range zones {
		for i := range 1 + random.IntN(4) {
			dataServer := goldenDataServer{Name: fmt.Sprintf("z%d-%d", zone, i), Zone: fmt.Sprint(zone),
				Removed: removes && oneIn(5), Down: downs && oneIn(8)}
			if unlabeled && oneIn(4) {
				dataServer.Zone = ""
			}
			c.DataServers = append(c.DataServers, dataServer)
		}
	}
	for range 1 + random.IntN(3) {
		ns := goldenNamespace{OnePerZone: oneIn(2), Shards: []goldenShard{}}
		replicas := 1 + random.IntN(min(3, len(c.DataServers)))
		if ns.OnePerZone {
			replicas = min(replicas, zones)
		}
		for range random.IntN(13) {
			shard := goldenShard{Changing: changes && oneIn(10), Splitting: splits && oneIn(10), Unsplittable: oneIn(4)}
			for _, member := range random.Perm(len(c.DataServers)) {
				sharesZone := slices.ContainsFunc(shard.Ensemble, func(other int) bool {
					return c.DataServers[other].Zone == c.DataServers[member].Zone
				})
				if len(shard.Ensemble) < replicas && !(ns.OnePerZone && sharesZone) {
					shard.Ensemble = append(shard.Ensemble, member)
				}
			}
			if !oneIn(8) {
				shard.Leader = &shard.Ensemble[random.IntN(len(shard.Ensemble))]
			}
			if oneIn(4) {
				shard.Overshoot = []float64{0.9, 1.1, 2.302, 2.308}[random.IntN(4)]
			}
			ns.Shards = append(ns.Shards, shard)
		}
		c.Namespaces = append(c.Namespaces, ns)
	}
	return c
}

// newStats returns the snapshot of c.
func (c *goldenCluster) newStats() *stats.ClusterStats {
	s := cluster(0)
	for _, dataServer := range c.DataServers {
		added := &stats.DataServerStats{Removed: dataServer.Removed, Down: dataServer.Down,
			DataServer: &proto.DataServer{Identity: &proto.DataServerIdentity{Internal: dataServer.Name}}}
		if dataServer.Zone != "" {
			added.Metadata = &proto.DataServerMetadata{Labels: map[string]string{"zone": dataServer.Zone}}
		}
		s.DataServers[dataServer.Name] = added
	}
	id := int64(0)
	for i, ns := range c.Namespaces {
		name := fmt.Sprintf("ns-%d", i)
		s.Namespaces[name] = &stats.NamespaceStats{Shards: make(map[int64]*stats.ShardStats)}
		if ns.OnePerZone {
			s.Namespaces[name].AntiAffinities = []*proto.AntiAffinity{{Labels: []string{"zone"}}}
		}
		for _, shard := range ns.Shards {
			added := addShard(s, name, id)
			for _, member := range shard.Ensemble {
				added.Ensemble = append(added.Ensemble, c.DataServers[member].Name)
			}
			if shard.Leader != nil {
				added.Leader = c.DataServers[*shard.Leader].Name
			}
			added.Changing, added.Splitting = shard.Changing, shard.Splitting
			added.Splittable, added.Overshoot = !shard.Unsplittable, shard.Overshoot
			id++
		}
	}
	return s
}

// setPlans fills in the plans of c.
func (c *goldenCluster) setPlans() {
	p, s := defaultPlanner(), c.newStats()
	for replicas := 1; replicas <= 3; replicas++ {
		ensemble, _ := p.Place(s, "ns-0", replicas, s.Namespaces["ns-0"].AntiAffinities, nil)
		c.Ensembles = append(c.Ensembles, ensemble)
	}
	c.Rounds = [][]string{}
	for {
		ops, blocked := p.Plan(s)
		if len(c.Rounds) == 0 {
			for _, replica := range blocked {
				reason, _, _ := strings.Cut(replica.Reason, ":")
				c.Blocked = append(c.Blocked, fmt.Sprintf("%s %d %s %s", replica.Namespace, replica.Shard,
					replica.DataServer, reason))
			}
		}
		if len(ops) == 0 {
			return
		}
		c.Rounds = append(c.Rounds, describe(ops))
		for _, op := range ops {
			apply(s, op)
			if split, ok := op.(*action.SplitAction); ok {
				s.GetShard(split.Shard).Overshoot = 0
			}
		}
	}
}

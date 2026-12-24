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

package shard

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/pkg/errors"
	gproto "google.golang.org/protobuf/proto"

	"github.com/oxia-db/oxia/common/constant"
	"github.com/oxia-db/oxia/common/process"
	"github.com/oxia-db/oxia/common/proto"
	oxiatime "github.com/oxia-db/oxia/common/time"
	"github.com/oxia-db/oxia/oxiad/common/errs"
	"github.com/oxia-db/oxia/oxiad/common/feature"
	"github.com/oxia-db/oxia/oxiad/common/quorum"
	controllerapi "github.com/oxia-db/oxia/oxiad/coordinator/controller"
	coordmetadata "github.com/oxia-db/oxia/oxiad/coordinator/metadata"
	"github.com/oxia-db/oxia/oxiad/coordinator/rpc"
)

// SplitController drives the shard split state machine through 4 phases
// (Bootstrap → CatchUp → Cutover → Finalize). It runs alongside the parent's
// Controller.
type SplitController struct {
	namespace     string
	parentShardId int64
	leftChildId   int64
	rightChildId  int64
	splitPoint    uint32

	metadata      coordmetadata.Metadata
	rpcProvider   rpc.ControllerRPCProvider
	eventListener controllerapi.ShardSplitEventListener

	// supportedFeaturesSupplier reports the features supported by each data
	// server, used to negotiate the feature set of the children's clean terms.
	supportedFeaturesSupplier feature.Supplier

	// requiredFeatures are, for each child, the features that an earlier
	// attempt to re-elect it found already enabled on it, which the next
	// attempts must pin (see checkChildFeatures)
	requiredFeatures map[int64][]proto.Feature

	catchUpRoundTimeout time.Duration

	// ctx ends with Close or with the split timeout, which bounds the phases
	// that can still be aborted. finalizeCtx only ends with Close: Finalize is
	// past the point of no return, and must complete the split however long it
	// takes.
	ctx               context.Context
	ctxCancel         context.CancelFunc
	finalizeCtx       context.Context
	finalizeCtxCancel context.CancelFunc
	wg                sync.WaitGroup
	logger            *slog.Logger
}

const DefaultSplitTimeout = 5 * time.Minute

// errNamespaceDeleted ends the split when its namespace is deleted.
var errNamespaceDeleted = errors.New("the namespace of the split is deleted")

// SplitControllerConfig holds the configuration needed to create a SplitController.
type SplitControllerConfig struct {
	Namespace     string
	ParentShardId int64
	Metadata      coordmetadata.Metadata
	RpcProvider   rpc.ControllerRPCProvider
	EventListener controllerapi.ShardSplitEventListener
	// Split is the split metadata of the parent shard: its child shards and
	// its split point.
	Split *proto.SplitMetadata

	// SupportedFeaturesSupplier reports the features supported by each data
	// server. Optional: when nil, no features are negotiated for the
	// children's clean terms.
	SupportedFeaturesSupplier feature.Supplier

	// SplitTimeout is the maximum duration of the split up to the point of no
	// return. If the split does not reach it within this time, it is aborted;
	// past it, the split keeps going until it completes.
	// Zero means use DefaultSplitTimeout.
	SplitTimeout time.Duration

	// CatchUpRoundTimeout is the maximum duration of a round of CatchUp or of
	// Cutover. Zero means use DefaultCatchUpRoundTimeout.
	CatchUpRoundTimeout time.Duration
}

// NewSplitController creates a new SplitController and starts it running
// in the background. It will pick up from whatever phase is persisted in
// the cluster status.
func NewSplitController(cfg SplitControllerConfig) *SplitController {
	supportedFeaturesSupplier := cfg.SupportedFeaturesSupplier
	if supportedFeaturesSupplier == nil {
		supportedFeaturesSupplier = feature.NoOpSupplier
	}
	sc := &SplitController{
		namespace:                 cfg.Namespace,
		parentShardId:             cfg.ParentShardId,
		metadata:                  cfg.Metadata,
		rpcProvider:               cfg.RpcProvider,
		eventListener:             cfg.EventListener,
		supportedFeaturesSupplier: supportedFeaturesSupplier,
		requiredFeatures:          make(map[int64][]proto.Feature),
		logger: slog.With(
			slog.String("component", "shard-split-controller"),
			slog.String("namespace", cfg.Namespace),
			slog.Int64("parent-shard", cfg.ParentShardId),
		),
	}

	splitTimeout := cfg.SplitTimeout
	if splitTimeout == 0 {
		splitTimeout = DefaultSplitTimeout
	}
	sc.catchUpRoundTimeout = cfg.CatchUpRoundTimeout
	if sc.catchUpRoundTimeout == 0 {
		sc.catchUpRoundTimeout = DefaultCatchUpRoundTimeout
	}
	sc.ctx, sc.ctxCancel = context.WithTimeout(context.Background(), splitTimeout)
	sc.finalizeCtx, sc.finalizeCtxCancel = context.WithCancel(context.Background())

	split := cfg.Split
	if split == nil || len(split.ChildShardIds) != 2 {
		sc.logger.Error("Parent shard split metadata not found")
		return sc
	}
	sc.leftChildId = split.ChildShardIds[0]
	sc.rightChildId = split.ChildShardIds[1]
	sc.splitPoint = split.SplitPoint

	sc.wg.Go(func() {
		process.DoWithLabels(
			sc.ctx,
			map[string]string{
				"oxia":      "shard-split-controller",
				"namespace": sc.namespace,
				"parent":    fmt.Sprintf("%d", sc.parentShardId),
			},
			sc.run,
		)
	})

	return sc
}

func (sc *SplitController) Close() {
	sc.ctxCancel()
	sc.finalizeCtxCancel()
	sc.wg.Wait()
}

func (sc *SplitController) run() {
	logRetry := func(err error, duration time.Duration) {
		sc.logger.Warn(
			"Split state machine step failed, retrying",
			slog.Any("error", err),
			slog.Duration("retry-after", duration),
		)
	}
	err := backoff.RetryNotify(func() error {
		return sc.driveStateMachine()
	}, oxiatime.NewBackOff(sc.ctx), logRetry)

	// Past the point of no return the split can only move forward: retry
	// Finalize until it completes, even past the split timeout. Closing the
	// controller leaves it for the next coordinator to resume.
	var phase proto.SplitPhase
	exists := false
	finalizeErr := backoff.RetryNotify(func() error {
		var loadErr error
		if phase, exists, loadErr = sc.currentPhase(); loadErr != nil {
			return loadErr
		}
		if !exists || phase != proto.SplitPhaseFinalize {
			return nil
		}
		return sc.runFinalize()
	}, oxiatime.NewBackOff(sc.finalizeCtx), logRetry)
	switch {
	case errors.Is(finalizeErr, errNamespaceDeleted):
		sc.logger.Info("The namespace is deleted, ending the split")
		sc.abortWithRetries(logRetry)
		return
	case exists && phase == proto.SplitPhaseFinalize:
		if finalizeErr != nil && sc.finalizeCtx.Err() == nil {
			// A shard of the split is gone, see updateShardMeta
			sc.logger.Warn("Split stopped, it resumes from its persisted state after a restart",
				slog.Any("error", finalizeErr))
		}
		return
	case finalizeErr != nil:
		// The controller closed before the phase could be loaded
		return
	case !exists:
		return
	}
	if err != nil && sc.ctx.Err() == nil {
		// A shard of the split is gone, see updateShardMeta
		sc.logger.Warn("Split stopped, it resumes from its persisted state after a restart", slog.Any("error", err))
	}

	// If we exited due to timeout/cancellation and the split isn't done,
	// abort and clean up.
	if sc.ctx.Err() != nil {
		sc.logger.Warn("Aborting split due to timeout or cancellation")
		sc.abortWithRetries(logRetry)
	}
}

// abortWithRetries runs the abort at least once, even when the controller is
// closing; closing stops its retries, and a split whose abort wasn't persisted
// resumes after a restart.
func (sc *SplitController) abortWithRetries(logRetry backoff.Notify) {
	if err := backoff.RetryNotify(sc.abort, oxiatime.NewBackOff(sc.finalizeCtx), logRetry); err != nil &&
		sc.finalizeCtx.Err() == nil {
		sc.logger.Warn("Failed to persist the split abort", slog.Any("error", err))
	}
}

func (sc *SplitController) driveStateMachine() error {
	for {
		if err := sc.ctx.Err(); err != nil {
			return backoff.Permanent(err)
		}

		phase, exists, err := sc.currentPhase()
		if err != nil {
			return err
		}
		if !exists {
			// Split is done or metadata was cleaned up
			return nil
		}
		if phase == proto.SplitPhaseFinalize {
			// Completed by run, without the split timeout
			return nil
		}

		sc.logger.Info("Running split phase", slog.String("phase", phase.String()))

		// GetPhaseOrDefault reads an unknown phase as Bootstrap
		switch phase {
		case proto.SplitPhaseCatchUp:
			err = sc.runCatchUp()
		case proto.SplitPhaseCutover:
			err = sc.runCutover()
		default:
			err = sc.runBootstrap()
		}

		if err != nil {
			return err
		}
	}
}

// currentPhase returns the phase of the split, false if the split is done, or
// errNamespaceDeleted.
func (sc *SplitController) currentPhase() (proto.SplitPhase, bool, error) {
	borrowedMeta, _, err := sc.metadata.GetShardStatus(sc.namespace, sc.parentShardId)
	if err != nil {
		return proto.SplitPhaseBootstrap, false, err
	}
	parentMeta := borrowedMeta.UnsafeBorrow()
	if err := checkNamespaceNotDeleted(parentMeta); err != nil {
		return proto.SplitPhaseBootstrap, false, err
	}
	if parentMeta.Split == nil {
		return proto.SplitPhaseBootstrap, false, nil
	}
	return parentMeta.Split.GetPhaseOrDefault(), true, nil
}

// checkNamespaceNotDeleted returns errNamespaceDeleted, which is not retried,
// if the namespace was deleted during the split. parentMeta is the metadata of
// the parent, nil if it is gone. A split that completes marks the parent
// Deleting too, but clears its split metadata in the same write.
func checkNamespaceNotDeleted(parentMeta *proto.ShardMetadata) error {
	if parentMeta == nil ||
		(parentMeta.Split != nil && parentMeta.GetStatusOrDefault() == proto.ShardStatusDeleting) {
		return backoff.Permanent(errNamespaceDeleted)
	}
	return nil
}

// updatePhase atomically updates the split phase on both parent and children,
// on their current metadata. A failed write is returned, and the step that
// updates the phase is retried.
func (sc *SplitController) updatePhase(newPhase proto.SplitPhase) error {
	_, exists, err := sc.metadata.GetNamespaceStatus(sc.namespace)
	if err != nil {
		return err
	}
	if !exists {
		sc.logger.Warn("namespace status not found while updating split phase",
			slog.String("namespace", sc.namespace),
			slog.String("phase", newPhase.String()))
		return nil
	}
	return sc.metadata.PatchNamespaceStatus(sc.namespace, func(status *proto.NamespaceStatus) (bool, error) {
		shards := status.Shards
		changed := false
		for _, shardId := range []int64{sc.parentShardId, sc.leftChildId, sc.rightChildId} {
			if meta, exists := shards[shardId]; exists && meta.Split != nil {
				meta.Split.Phase = newPhase
				changed = true
			}
		}
		return changed, nil
	})
}

// runBootstrap validates preconditions, fences the members of the children's
// ensembles, picks the leader of each child, and adds every member of the
// children's ensembles as an observer follower on the parent leader.
func (sc *SplitController) runBootstrap() error {
	sc.logger.Info("Phase Bootstrap: fencing children and adding as observers")

	parentMeta, err := sc.loadParentMeta()
	if err != nil {
		return err
	}
	if parentMeta == nil || parentMeta.Leader == nil {
		return errors.New("parent shard has no leader")
	}
	if parentMeta.GetStatusOrDefault() != proto.ShardStatusSteadyState {
		return errors.New("parent shard is not in steady state")
	}
	parentLeader := parentMeta.Leader
	parentTerm := parentMeta.Term

	// Step 1: Fence each child and pick its leader (if not already done).
	for _, childId := range []int64{sc.leftChildId, sc.rightChildId} {
		if err := sc.fenceAndResetChild(childId, parentTerm); err != nil {
			return err
		}
	}

	// Step 2: Add every member of each child as an observer on the parent
	// leader, using the same parent term the children were fenced with. If
	// the parent had a new election in the meantime, AddFollower fails with
	// an invalid-term error and Bootstrap is retried from scratch.
	for _, childId := range []int64{sc.leftChildId, sc.rightChildId} {
		if err := sc.addChildObservers(childId, parentLeader, parentTerm, parentMeta.GetInt32HashRange()); err != nil {
			return err
		}
	}

	// Record the parent term and child leaders used during bootstrap so
	// CatchUp can detect if a parent or child leader election invalidated
	// the observer cursors.
	childLeaders := make(map[int64]string)
	for _, childId := range []int64{sc.leftChildId, sc.rightChildId} {
		childMeta, err := sc.loadShardMeta(childId)
		if err != nil {
			return err
		}
		if childMeta != nil && childMeta.Leader != nil {
			childLeaders[childId] = childMeta.Leader.GetInternal()
		}
	}
	if err := sc.updateParentMeta(func(meta *proto.ShardMetadata) {
		meta.Split.ParentTermAtBootstrap = parentTerm
		meta.Split.ChildLeadersAtBootstrap = childLeaders
	}); err != nil {
		return err
	}

	return sc.updatePhase(proto.SplitPhaseCatchUp)
}

// fenceAndResetChild fences a child shard's ensemble and picks its leader.
// The child is fenced at the parent's current term: the observer cursors that
// stream parent data to the members of the child run at the parent's term, and
// the data server converts a member into an observer-follower only when the
// cursor's term matches the child's term (see shardsDirector.GetOrCreateFollower).
// The child is elected only in Finalize: until then, its members get its data
// from the parent. Skipped if the child already has a leader at that term
// (from a previous Bootstrap run).
func (sc *SplitController) fenceAndResetChild(childId int64, parentTerm int64) error {
	childMeta, err := sc.loadShardMeta(childId)
	if err != nil {
		return err
	}
	if childMeta == nil {
		return errors.Errorf("child shard %d not found", childId)
	}

	if childMeta.Leader != nil && childMeta.Term == parentTerm {
		sc.logger.Info("Child already has leader, skipping fence/reset",
			slog.Int64("child-shard", childId),
			slog.Any("leader", childMeta.Leader),
		)
		return nil
	}

	childTerm := parentTerm
	termOptions, err := sc.metadata.GetNamespaceTermOptions(sc.namespace)
	if err != nil {
		return err
	}
	// Record the term before fencing with it: the data servers refuse to delete
	// a shard in an older term than theirs, and the child can be deleted with
	// its namespace even if this attempt fails. Without a leader, the child is
	// fenced again.
	if err := sc.updateChildMeta(childId, func(meta *proto.ShardMetadata) {
		meta.Term = childTerm
		meta.Leader = nil
	}); err != nil {
		return err
	}
	headEntries, _, err := sc.fenceEnsemble(sc.ctx, childId, childTerm, childMeta.Ensemble, termOptions)
	if err != nil {
		return errors.Wrapf(err, "failed to fence child shard %d", childId)
	}

	childLeader := sc.pickLeader(headEntries)

	// The members of the child get their data from the snapshot that the
	// parent sends to its observers, and CatchUp and Cutover measure what they
	// received with the offsets they report: they must only cover data of this
	// term of the parent. A member can have data already, e.g. when a leader
	// election of the parent sent the split back to Bootstrap. It reports it
	// until the installation of the new snapshot wipes it, so the split could
	// pass the point of no return in the meantime, and then lose the data when
	// fencing the parent aborts the installation.
	for member := range headEntries {
		if err := sc.resetChildMember(childId, childTerm, member); err != nil {
			return errors.Wrapf(err, "failed to reset member %s of child shard %d", member.GetNameOrDefault(), childId)
		}
	}

	if err := sc.updateChildMeta(childId, func(meta *proto.ShardMetadata) {
		meta.Leader = childLeader
		meta.Status = proto.ShardStatusSteadyState
	}); err != nil {
		return err
	}

	sc.logger.Info("Child fenced",
		slog.Int64("child-shard", childId),
		slog.Any("child-leader", childLeader),
		slog.Int64("term", childTerm),
	)
	return nil
}

// resetChildMember deletes the copy of a child shard on a member of its
// ensemble, and fences it again in the child's term, with an empty copy. Until
// the split passes the point of no return, the parent has all the data of its
// children.
func (sc *SplitController) resetChildMember(childId int64, childTerm int64,
	member *proto.DataServerIdentity) error {
	if _, err := sc.rpcProvider.DeleteShard(sc.ctx, member, &proto.DeleteShardRequest{
		Namespace: sc.namespace,
		Shard:     childId,
		Term:      childTerm,
	}); err != nil {
		return err
	}
	termOptions, err := sc.metadata.GetNamespaceTermOptions(sc.namespace)
	if err != nil {
		return err
	}
	_, err = sc.rpcProvider.NewTerm(sc.ctx, member, &proto.NewTermRequest{
		Namespace: sc.namespace,
		Shard:     childId,
		Term:      childTerm,
		Options:   termOptions,
	})
	return err
}

// addChildObservers adds every member of a child's ensemble as an observer
// follower on the parent leader, so that the parent streams snapshots and WAL
// entries to each of them: a majority of the child must hold the child's data
// before the split passes the point of no return (see runCutover). A member
// that the parent can't reach yet gets them once it is back. The range of the
// parent tells the child which of the notifications of the parent it delivers.
func (sc *SplitController) addChildObservers(childId int64, parentLeader *proto.DataServerIdentity,
	parentTerm int64, parentHashRange *proto.HashRange) error {
	childMeta, err := sc.loadShardMeta(childId)
	if err != nil {
		return err
	}
	if childMeta == nil || childMeta.Leader == nil {
		return errors.Errorf("child shard %d has no leader", childId)
	}

	// The child inherits the features enabled on the parent. Past the point of
	// no return, every member that takes part in its clean term must support
	// them: the child stays without a leader otherwise, and the split can
	// neither complete nor abort (see reelectChild). Report the features that
	// the whole child ensemble supports, a member whose features are not known
	// yet counting as supporting none, so that the parent leader refuses the
	// child if they don't cover the features enabled on the parent: before the
	// parent is frozen, the split can still be aborted.
	childFeatures := feature.Negotiate(sc.supportedFeaturesSupplier(childMeta.Ensemble), len(childMeta.Ensemble))

	for _, member := range childMeta.Ensemble {
		_, err := sc.rpcProvider.AddFollower(sc.ctx, parentLeader, &proto.AddFollowerRequest{
			Namespace:    sc.namespace,
			Shard:        sc.parentShardId,
			Term:         parentTerm,
			FollowerName: member.GetInternal(),
			FollowerHeadEntryId: &proto.EntryId{
				Term:   -1,
				Offset: -1,
			},
			Observer:    true,
			TargetShard: &childId,
			SplitHashRange: &proto.Int32HashRange{
				MinHashInclusive: childMeta.GetInt32HashRange().GetMin(),
				MaxHashInclusive: childMeta.GetInt32HashRange().GetMax(),
			},
			SplitParentHashRange: &proto.Int32HashRange{
				MinHashInclusive: parentHashRange.GetMin(),
				MaxHashInclusive: parentHashRange.GetMax(),
			},
			FollowerFeatures: &proto.FollowerFeatures{Supported: childFeatures},
		})
		if err != nil {
			return errors.Wrapf(err, "failed to add member %s of child %d as observer on parent",
				member.GetNameOrDefault(), childId)
		}
	}

	sc.logger.Info("Added the members of the child as observers on parent",
		slog.Int64("child-shard", childId),
		slog.Any("ensemble", childMeta.Ensemble),
	)
	return nil
}

// DefaultCatchUpRoundTimeout is the maximum time to wait for children to reach a
// snapshot of the parent's commitOffset. If the round times out, re-read
// the parent's commitOffset and try again.
const DefaultCatchUpRoundTimeout = 10 * time.Second

// runCatchUp monitors children's commitOffset until they reach the parent's
// current position. Uses a round-based algorithm: snapshot the parent's
// commitOffset, wait up to the round timeout for both children to reach it. If the round
// expires (parent under heavy write load), re-read and try again.
//
// The commit offset of a member of a child is the offset of the parent's
// entries that it applied: as an observer of the parent, it applies them up to
// the commit offset that the parent advertises (see waitForChildCommitOffset).
func (sc *SplitController) runCatchUp() error {
	sc.logger.Info("Phase CatchUp: monitoring observer progress")

	for {
		if err := sc.ctx.Err(); err != nil {
			return backoff.Permanent(err)
		}

		if _, stale, err := sc.checkObserverCursorsStale(); err != nil {
			return err
		} else if stale {
			return sc.updatePhase(proto.SplitPhaseBootstrap)
		}

		caughtUp, err := sc.runCatchUpRound()
		if err != nil {
			return err
		}
		if caughtUp {
			sc.logger.Info("All children caught up")
			return sc.updatePhase(proto.SplitPhaseCutover)
		}
	}
}

// checkObserverCursorsStale detects if a parent or child leader election has
// invalidated the observer cursors set up during Bootstrap, in which case the
// caller must reset the phase to Bootstrap. It returns the parent metadata it
// checked.
func (sc *SplitController) checkObserverCursorsStale() (*proto.ShardMetadata, bool, error) {
	parentMeta, err := sc.loadParentMeta()
	if err != nil {
		return nil, false, err
	}
	if err := checkNamespaceNotDeleted(parentMeta); err != nil {
		return nil, false, err
	}
	if parentMeta.Split == nil {
		return nil, false, errors.New("parent or split metadata missing")
	}

	// Parent leader election: observer cursors are closed when the old leader
	// is fenced, so they need to be re-added on the new leader. Bootstrap
	// records the parent term before moving to CatchUp, so it is set even when
	// it is 0, the first term of a shard.
	if parentMeta.Term != parentMeta.Split.ParentTermAtBootstrap {
		sc.logger.Warn("Parent term changed since bootstrap, resetting to Bootstrap",
			slog.Int64("bootstrap-term", parentMeta.Split.ParentTermAtBootstrap),
			slog.Int64("current-term", parentMeta.Term),
		)
		return parentMeta, true, nil
	}

	// Child leader election: the observer cursor targets the old (dead) leader.
	// Remove the stale cursor and fall back to Bootstrap to re-add.
	removed, err := sc.removeStaleChildObservers(parentMeta)
	return parentMeta, removed, err
}

// removeStaleChildObservers checks if any child leader changed since Bootstrap.
// If so, removes the stale observer cursor from the parent and returns true.
func (sc *SplitController) removeStaleChildObservers(parentMeta *proto.ShardMetadata) (bool, error) {
	if parentMeta.Split.ChildLeadersAtBootstrap == nil || parentMeta.Leader == nil {
		return false, nil
	}
	for _, childId := range []int64{sc.leftChildId, sc.rightChildId} {
		childMeta, err := sc.loadShardMeta(childId)
		if err != nil {
			return false, err
		}
		if childMeta == nil || childMeta.Leader == nil {
			continue
		}
		bootstrapLeader, ok := parentMeta.Split.ChildLeadersAtBootstrap[childId]
		if !ok || childMeta.Leader.GetInternal() == bootstrapLeader {
			continue
		}

		sc.logger.Warn("Child leader changed since bootstrap, removing stale observer and resetting to Bootstrap",
			slog.Int64("child-shard", childId),
			slog.String("old-leader", bootstrapLeader),
			slog.String("new-leader", childMeta.Leader.GetInternal()),
		)
		if _, err := sc.rpcProvider.RemoveObserver(sc.ctx, parentMeta.Leader, &proto.RemoveObserverRequest{
			Namespace:    sc.namespace,
			Shard:        sc.parentShardId,
			Term:         parentMeta.Term,
			FollowerName: bootstrapLeader,
			TargetShard:  childId,
		}); err != nil {
			sc.logger.Warn("Failed to remove the stale observer",
				slog.Int64("child-shard", childId),
				slog.String("old-leader", bootstrapLeader),
				slog.Any("error", err),
			)
		}
		return true, nil
	}
	return false, nil
}

// runCatchUpRound snapshots the parent's commitOffset and waits up to
// the catch-up round timeout for both children to reach it. Returns true if all
// children caught up, false if the round timed out (caller should retry).
func (sc *SplitController) runCatchUpRound() (bool, error) {
	parentMeta, err := sc.loadParentMeta()
	if err != nil {
		return false, err
	}
	if parentMeta == nil || parentMeta.Leader == nil {
		return false, errors.New("parent has no leader")
	}

	parentStatus, err := sc.rpcProvider.GetStatus(sc.ctx, parentMeta.Leader, &proto.GetStatusRequest{
		Shard: sc.parentShardId,
	})
	if err != nil {
		return false, err
	}
	target := parentStatus.CommitOffset

	sc.logger.Info("CatchUp round: waiting for children to reach target",
		slog.Int64("target-commit-offset", target),
	)

	roundCtx, roundCancel := context.WithTimeout(sc.ctx, sc.catchUpRoundTimeout)
	defer roundCancel()

	for _, childId := range []int64{sc.leftChildId, sc.rightChildId} {
		if err := sc.waitForChildCommitOffset(roundCtx, childId, target); err != nil {
			if roundCtx.Err() != nil {
				sc.logger.Info("CatchUp round timed out, retrying",
					slog.Int64("child-shard", childId),
					slog.Int64("target", target),
				)
				return false, nil
			}
			return false, err
		}
	}
	return true, nil
}

// runCutover freezes the parent — stopping new writes while keeping its
// observer cursors alive — so the children can drain the final tail up to the
// parent's frozen head. Once the leader and a majority of each child have
// APPLIED that tail, the split reaches the point of no return and moves to
// Finalize, which fences the parent (see runFinalize).
//
// Freezing before fencing closes the gap where fencing the parent destroys the
// observer cursors that feed the children: by the time we fence, the children
// already hold everything up to the parent's final offset.
func (sc *SplitController) runCutover() error {
	sc.logger.Info("Phase Cutover: freezing parent and draining its tail")

	// If a parent or child leader election invalidated the observer cursors
	// since bootstrap, rebuild them before cutover. Unfreeze the parent first
	// in case an earlier cutover attempt had frozen it: Bootstrap and CatchUp
	// don't freeze it, and a reset that fails is retried in Cutover.
	if parentMeta, stale, err := sc.checkObserverCursorsStale(); err != nil {
		return err
	} else if stale {
		sc.unfreezeParentBestEffort(parentMeta.Leader, parentMeta.Term)
		return sc.updatePhase(proto.SplitPhaseBootstrap)
	}

	parentMeta, err := sc.loadParentMeta()
	if err != nil {
		return err
	}
	if parentMeta == nil || parentMeta.Leader == nil {
		return errors.New("parent shard has no leader")
	}
	parentLeader := parentMeta.Leader
	parentTerm := parentMeta.Term

	// Step 1: Freeze the parent. It stops accepting new writes but is NOT
	// fenced, so its observer cursors keep streaming. The head offset stops
	// advancing at the returned value — the final offset for the cutover.
	freezeResp, err := sc.rpcProvider.FreezeShard(sc.ctx, parentLeader, &proto.FreezeShardRequest{
		Namespace: sc.namespace,
		Shard:     sc.parentShardId,
		Term:      parentTerm,
		Frozen:    true,
	})
	if err != nil {
		return errors.Wrap(err, "failed to freeze parent during cutover")
	}
	parentFinalOffset := freezeResp.HeadOffset

	sc.logger.Info("Parent frozen",
		slog.Int64("term", parentTerm),
		slog.Int64("final-offset", parentFinalOffset),
	)

	// Step 2: Wait for the leader and a majority of each child to APPLY every
	// entry up to the parent's frozen head (see waitForChildCommitOffset).
	// Receiving them is not enough: a child applies the parent's
	// entries with the split filter only while it observes the parent. Once
	// re-elected (see runFinalize), it would apply the rest without the filter,
	// and keep the records of the other child. A child applies the entries up
	// to the commit offset the parent advertises: the parent advertises it to
	// the observers even with no new entry to carry it, so the children apply
	// the whole tail once the parent committed it.
	// Re-check observer staleness after each round, so a parent/child election
	// during the wait falls back to Bootstrap instead of hanging, or instead of
	// passing the point of no return right after the last round.
	for {
		if err := sc.ctx.Err(); err != nil {
			return backoff.Permanent(err)
		}
		caughtUp := sc.cutoverCatchUpRound(parentFinalOffset)
		if parentMeta, stale, err := sc.checkObserverCursorsStale(); err != nil {
			return err
		} else if stale {
			sc.unfreezeParentBestEffort(parentMeta.Leader, parentMeta.Term)
			return sc.updatePhase(proto.SplitPhaseBootstrap)
		}
		if caughtUp {
			break
		}
	}

	sc.logger.Info("Children applied parent tail, passing the point of no return",
		slog.Int64("final-offset", parentFinalOffset),
	)

	// Step 3: The point of no return. The parent is frozen and the children
	// hold everything up to parentFinalOffset, so the split can only complete
	// from here. From now on, neither a retry nor a coordinator restart rolls
	// the split back, and the parent's shard controller no longer elects the
	// parent. A leader election of the parent can still start between the last
	// check of the observer cursors and the point of no return: it closes them,
	// so the split starts over from Bootstrap instead.
	passed, err := sc.passPointOfNoReturn(parentLeader, parentTerm)
	if err != nil || passed {
		return err
	}
	sc.logger.Warn("Parent leader election started before the point of no return, resetting to Bootstrap",
		slog.Int64("frozen-term", parentTerm),
		slog.Any("frozen-leader", parentLeader),
	)
	sc.unfreezeParentBestEffort(parentLeader, parentTerm)
	return sc.updatePhase(proto.SplitPhaseBootstrap)
}

// passPointOfNoReturn moves the split to Finalize, and records the parent
// without a leader, in the new term runFinalize fences it with, in a single
// status update. It does so only if the parent still has the leader and the
// term it was frozen with. A leader election of the parent that started since
// then has stored a new term: the leader it elects accepts writes that the
// children never receive, so the split must not complete. A leader election
// makes the same check the other way, in the update that starts it (see
// newTerm in the election package). passPointOfNoReturn reports whether the split
// passed the point of no return.
func (sc *SplitController) passPointOfNoReturn(frozenLeader *proto.DataServerIdentity, frozenTerm int64) (bool, error) {
	setFinalizePhase := func(meta *proto.ShardMetadata) {
		if meta.Split != nil {
			meta.Split.Phase = proto.SplitPhaseFinalize
		}
	}
	return sc.updateShardsMetaIf(func(shards map[int64]*proto.ShardMetadata) bool {
		parent := shards[sc.parentShardId]
		return parent.GetTerm() == frozenTerm &&
			parent.GetLeader().GetNameOrDefault() == frozenLeader.GetNameOrDefault()
	}, map[int64]func(meta *proto.ShardMetadata){
		sc.leftChildId:  setFinalizePhase,
		sc.rightChildId: setFinalizePhase,
		sc.parentShardId: func(meta *proto.ShardMetadata) {
			setFinalizePhase(meta)
			meta.Term = frozenTerm + 1
			meta.Leader = nil
			meta.Status = proto.ShardStatusElection
		},
	})
}

// runFinalize completes a split past the point of no return: it fences the
// parent, re-elects the children in clean terms, and marks the parent for
// deletion. The leader and a majority of each child already hold the child's
// data (see runCutover), and the re-election keeps it: the child leader sends
// its followers only the entries that they miss.
// Every step can be repeated, so a failed attempt, or a coordinator restart,
// runs Finalize again from the start.
func (sc *SplitController) runFinalize() error {
	parentMeta, err := sc.loadParentMeta()
	if err != nil {
		return err
	}
	if err := checkNamespaceNotDeleted(parentMeta); err != nil {
		return err
	}
	if parentMeta.Split == nil {
		// The split already completed
		return nil
	}

	sc.logger.Info("Phase Finalize: fencing parent and re-electing children")

	// Step 1: Fence the parent with the term it got at the point of no return.
	// This stops the parent for good and kills the (now fully-drained)
	// observer cursors. The children already hold everything up to the
	// parent's final offset, so no data is lost. Fencing again with the same
	// term, on a retry, succeeds as well.
	// Parent is being torn down (Deleting) after this fence, so its term
	// options are irrelevant — pass nil.
	if _, _, err := sc.fenceEnsemble(sc.finalizeCtx, sc.parentShardId, parentMeta.Term, parentMeta.Ensemble, nil); err != nil {
		return errors.Wrap(err, "failed to fence parent")
	}

	sc.logger.Info("Parent fenced", slog.Int64("term", parentMeta.Term))

	// Step 2: Re-elect child leaders in a clean term (independent of parent).
	for _, childId := range []int64{sc.leftChildId, sc.rightChildId} {
		if err := sc.reelectChild(sc.finalizeCtx, childId); err != nil {
			return errors.Wrapf(err, "failed to re-elect child %d leader", childId)
		}
	}

	// Step 3: Clear split metadata from children and mark parent for deletion.
	// Children are now independent shards.
	if err := sc.detachChildren(); err != nil {
		return err
	}

	// Step 4: Notify the coordinator. This triggers the parent shard
	// controller's DeleteShard (which retries indefinitely with backoff)
	// and recomputes shard assignments so clients discover the children.
	sc.eventListener.SplitComplete(sc.parentShardId, sc.leftChildId, sc.rightChildId)

	return nil
}

// detachChildren clears the split metadata from the children and from the
// parent, and marks the parent for deletion: the split controller's job is
// done, and the parent shard controller handles the actual deletion.
// All of it is a single status update: the shard assignments can be recomputed
// at any time, and must show either the parent or both children, never a mix.
func (sc *SplitController) detachChildren() error {
	return sc.updateShardsMeta(map[int64]func(meta *proto.ShardMetadata){
		sc.leftChildId: func(meta *proto.ShardMetadata) {
			meta.Split = nil
		},
		sc.rightChildId: func(meta *proto.ShardMetadata) {
			meta.Split = nil
		},
		sc.parentShardId: func(meta *proto.ShardMetadata) {
			meta.Status = proto.ShardStatusDeleting
			meta.Split = nil
		},
	})
}

// cutoverCatchUpRound waits up to the catch-up round timeout for both children to
// APPLY every entry up to the parent's frozen head (see runCutover). Returns
// true if both reached it, false if the round timed out (the caller retries).
// Because the parent is frozen, the target is fixed.
func (sc *SplitController) cutoverCatchUpRound(target int64) bool {
	roundCtx, roundCancel := context.WithTimeout(sc.ctx, sc.catchUpRoundTimeout)
	defer roundCancel()

	for _, childId := range []int64{sc.leftChildId, sc.rightChildId} {
		if err := sc.waitForChildCommitOffset(roundCtx, childId, target); err != nil {
			sc.logger.Info("Cutover round timed out, retrying",
				slog.Int64("child-shard", childId),
				slog.Int64("target", target),
				slog.Any("error", err),
			)
			return false
		}
	}
	return true
}

// unfreezeParentBestEffort lifts a write-freeze previously placed on the parent
// leader in the given term, so it resumes serving writes. Used when cutover
// falls back to Bootstrap or aborts before fencing. Best-effort: the freeze is
// kept in the memory of the leader, so a new parent term or a restart of the
// leader clears it on its own, and after fencing the parent is gone anyway.
func (sc *SplitController) unfreezeParentBestEffort(leader *proto.DataServerIdentity, term int64) {
	if leader == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := sc.rpcProvider.FreezeShard(ctx, leader, &proto.FreezeShardRequest{
		Namespace: sc.namespace,
		Shard:     sc.parentShardId,
		Term:      term,
		Frozen:    false,
	}); err != nil {
		sc.logger.Warn("Failed to unfreeze parent (best-effort)", slog.Any("error", err))
	}
}

// abort cleans up a failed/timed-out split that has not yet fenced the parent,
// or one in any phase whose namespace is deleted.
// It unfreezes the parent (if cutover had frozen it), removes observer cursors
// from the parent, deletes child shards from status, clears the parent's split
// metadata, and notifies the coordinator. It returns the errors to retry: the
// split is kept until the parent and the children can be loaded, and the abort
// is persisted. The unfreeze and the removal of the observers are best-effort.
func (sc *SplitController) abort() error {
	// Use a fresh context since the split context is cancelled.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	parentMeta, err := sc.loadParentMeta()
	if err != nil {
		return err
	}
	childrenMeta, err := sc.loadChildrenMeta()
	if err != nil {
		return err
	}

	// Remove observer cursors from parent leader (best-effort).
	// Only needed if we reached Bootstrap (observers were added).
	if parentMeta != nil && parentMeta.Split != nil && parentMeta.Leader != nil {
		phase := parentMeta.Split.GetPhaseOrDefault()
		if phase == proto.SplitPhaseBootstrap || phase == proto.SplitPhaseCatchUp || phase == proto.SplitPhaseCutover {
			for _, childId := range []int64{sc.leftChildId, sc.rightChildId} {
				childMeta := childrenMeta[childId]
				if childMeta.GetLeader() == nil {
					continue
				}
				for _, member := range childMeta.Ensemble {
					_, err := sc.rpcProvider.RemoveObserver(ctx, parentMeta.Leader, &proto.RemoveObserverRequest{
						Namespace:    sc.namespace,
						Shard:        sc.parentShardId,
						Term:         parentMeta.Term,
						FollowerName: member.GetInternal(),
						TargetShard:  childId,
					})
					if err != nil {
						sc.logger.Warn("Failed to remove observer during abort",
							slog.Int64("child-shard", childId),
							slog.Any("member", member),
							slog.Any("error", err),
						)
					}
				}
			}
		}
	}

	// Lift any write-freeze placed on the parent during cutover so it resumes
	// serving (best-effort; a new term would clear it anyway).
	sc.unfreezeParentBestEffort(parentMeta.GetLeader(), parentMeta.GetTerm())

	deleting, err := sc.removeSplit()
	if err != nil {
		return err
	}
	if deleting {
		sc.logger.Info("Split ended, its shards are being deleted")
		sc.eventListener.SplitDeleted(sc.parentShardId)
		return nil
	}

	sc.logger.Info("Split aborted, parent restored")

	// Notify coordinator to clean up child controllers and recompute assignments.
	sc.eventListener.SplitAborted(sc.parentShardId, sc.leftChildId, sc.rightChildId)
	return nil
}

// removeSplit deletes the child shards and clears the parent's split metadata
// in a single status write. The coordinator can stop between two writes, e.g.
// when it crashes, and the next one resumes the split from the stored status:
// a split with a child missing can't complete, and its Cutover keeps the
// parent frozen until the split times out again.
//
// A child that is Deleting, because its namespace was deleted, is kept without
// its split metadata, and removeSplit returns true: its shard controller was
// waiting for that to delete it from its data servers. It must not start before
// the split controller and the observer cursors are done with these data
// servers: a request that reaches one after the deletion creates the shard
// again.
func (sc *SplitController) removeSplit() (bool, error) {
	_, exists, err := sc.metadata.GetNamespaceStatus(sc.namespace)
	if err != nil {
		return false, err
	}
	if !exists {
		sc.logger.Warn("namespace status not found while removing the split",
			slog.String("namespace", sc.namespace))
		return false, nil
	}
	deleting := false
	err = sc.metadata.PatchNamespaceStatus(sc.namespace, func(status *proto.NamespaceStatus) (bool, error) {
		shards := status.Shards
		changed := false
		for _, childId := range []int64{sc.leftChildId, sc.rightChildId} {
			child, exists := shards[childId]
			switch {
			case !exists:
				continue
			case child.GetStatusOrDefault() == proto.ShardStatusDeleting:
				child.Split = nil
				deleting = true
			default:
				delete(shards, childId)
			}
			changed = true
		}
		if parent, exists := shards[sc.parentShardId]; exists && parent.Split != nil {
			parent.Split = nil
			changed = true
		}
		return changed, nil
	})
	return deleting, err
}

// --- Helper methods ---

func (sc *SplitController) loadParentMeta() (*proto.ShardMetadata, error) {
	return sc.loadShardMeta(sc.parentShardId)
}

// loadShardMeta returns a copy of the metadata of the shard, nil if it doesn't
// exist, or the error of the status load.
func (sc *SplitController) loadShardMeta(shardId int64) (*proto.ShardMetadata, error) {
	meta, exists, err := sc.metadata.GetShardStatus(sc.namespace, shardId)
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, nil //nolint:nilnil
	}
	return gproto.Clone(meta.UnsafeBorrow()).(*proto.ShardMetadata), nil //nolint:revive
}

// loadChildrenMeta returns copies of the metadata of the child shards, nil for
// a child that doesn't exist.
func (sc *SplitController) loadChildrenMeta() (map[int64]*proto.ShardMetadata, error) {
	childrenMeta := make(map[int64]*proto.ShardMetadata, 2)
	for _, childId := range []int64{sc.leftChildId, sc.rightChildId} {
		childMeta, err := sc.loadShardMeta(childId)
		if err != nil {
			return nil, err
		}
		childrenMeta[childId] = childMeta
	}
	return childrenMeta, nil
}

func (sc *SplitController) updateParentMeta(fn func(meta *proto.ShardMetadata)) error {
	return sc.updateShardMeta(sc.parentShardId, fn)
}

func (sc *SplitController) updateChildMeta(childId int64, fn func(meta *proto.ShardMetadata)) error {
	return sc.updateShardMeta(childId, fn)
}

// updateShardMeta persists a change to a shard's metadata, applied to its
// current metadata: the shard controller updates the same shard concurrently,
// e.g. with the outcome of a leader election, which a write of an earlier copy
// would revert. A shard that is gone returns a permanent error: the split
// stops, and resumes from its persisted state after a restart. A failed write
// is returned, and the step that made it is retried: it applies the change to
// the current metadata again. Once the namespace is deleted, nothing is written,
// so that the shards stay Deleting, and errNamespaceDeleted is returned.
func (sc *SplitController) updateShardMeta(shardId int64, fn func(meta *proto.ShardMetadata)) error {
	return sc.updateShardsMeta(map[int64]func(meta *proto.ShardMetadata){shardId: fn})
}

// updateShardsMeta persists changes to the metadata of several shards in a
// single status update, applied to their current metadata: all of them, or
// none if one of the shards is gone, as in updateShardMeta.
func (sc *SplitController) updateShardsMeta(updates map[int64]func(meta *proto.ShardMetadata)) error {
	_, err := sc.updateShardsMetaIf(nil, updates)
	return err
}

// updateShardsMetaIf is updateShardsMeta, applied only if precondition, when
// set, holds for the current metadata of the shards. It reports whether the
// changes were applied.
func (sc *SplitController) updateShardsMetaIf(
	precondition func(shards map[int64]*proto.ShardMetadata) bool,
	updates map[int64]func(meta *proto.ShardMetadata),
) (bool, error) {
	_, exists, err := sc.metadata.GetNamespaceStatus(sc.namespace)
	if err != nil {
		return false, err
	}
	if !exists {
		sc.logger.Warn("namespace status not found while updating shards metadata",
			slog.String("namespace", sc.namespace))
		return false, nil
	}
	var notFound error
	applied := false
	err = sc.metadata.PatchNamespaceStatus(sc.namespace, func(status *proto.NamespaceStatus) (bool, error) {
		shards := status.Shards
		notFound = nil
		applied = false
		if err := checkNamespaceNotDeleted(shards[sc.parentShardId]); err != nil {
			return false, err
		}
		for shardId := range updates {
			if _, exists := shards[shardId]; !exists {
				notFound = errors.Errorf("shard %d not found while updating shards metadata", shardId)
				return false, nil
			}
		}
		if precondition != nil && !precondition(shards) {
			return false, nil
		}
		for shardId, fn := range updates {
			fn(shards[shardId])
		}
		applied = true
		return true, nil
	})
	if err != nil {
		return false, err
	}
	if notFound != nil {
		return false, backoff.Permanent(notFound)
	}
	return applied, nil
}

// fenceEnsemble sends NewTerm to all ensemble members and returns the
// head entry IDs for nodes that responded successfully, and the union of the
// features that they report as already enabled in their database. options
// carries the namespace's term settings (notifications + key sorting) so a
// freshly fenced child inherits them; pass nil when fencing a shard that is
// being torn down (e.g. the parent during Finalize), where the settings are
// irrelevant.
func (sc *SplitController) fenceEnsemble(
	ctx context.Context,
	shardId int64,
	term int64,
	ensemble []*proto.DataServerIdentity,
	options *proto.NewTermOptions,
) (map[*proto.DataServerIdentity]*proto.EntryId, []proto.Feature, error) {
	type fenceResult struct {
		server   *proto.DataServerIdentity
		response *proto.NewTermResponse
		err      error
	}

	ch := make(chan fenceResult, len(ensemble))
	wg := sync.WaitGroup{}

	for _, server := range ensemble {
		pinnedServer := server
		wg.Go(func() {
			res, err := sc.rpcProvider.NewTerm(ctx, pinnedServer, &proto.NewTermRequest{
				Namespace: sc.namespace,
				Shard:     shardId,
				Term:      term,
				Options:   options,
			})
			ch <- fenceResult{server: pinnedServer, response: res, err: err}
		})
	}

	go func() {
		wg.Wait()
		close(ch)
	}()

	results := make(map[*proto.DataServerIdentity]*proto.EntryId)
	var enabledFeatures []proto.Feature
	var lastErr error
	for r := range ch {
		if r.err != nil {
			sc.logger.Warn("NewTerm failed for server",
				slog.Int64("shard", shardId),
				slog.Any("server", r.server),
				slog.Any("error", r.err),
			)
			lastErr = r.err
			continue
		}
		results[r.server] = r.response.GetHeadEntryId()
		enabledFeatures = feature.Union(enabledFeatures, r.response.GetFeaturesEnabled())
	}

	// Require majority
	majority := quorum.Majority(len(ensemble))
	if len(results) < majority {
		return nil, nil, errors.Wrapf(lastErr, "failed to reach quorum for NewTerm on shard %d (got %d/%d)",
			shardId, len(results), len(ensemble))
	}

	return results, enabledFeatures, nil
}

// pickLeader chooses the server with the highest term/offset from the
// fencing results.
func (*SplitController) pickLeader(entries map[*proto.DataServerIdentity]*proto.EntryId) *proto.DataServerIdentity {
	var best *proto.DataServerIdentity
	var bestEntry *proto.EntryId

	for server, entry := range entries {
		if bestEntry == nil ||
			entry.Term > bestEntry.Term ||
			(entry.Term == bestEntry.Term && entry.Offset > bestEntry.Offset) {
			best = server
			bestEntry = entry
		}
	}

	return best
}

// waitForChildCommitOffset polls until the leader of the child, and a majority
// of the child's ensemble that includes it, applied the parent's entries up to
// the target. The parent is deleted once the split completes: a majority of the
// child must hold the child's data by then, so that the loss of a member, like
// the loss of a member of any other shard, can't lose it. The child leader must
// hold it too, as Finalize elects it again: its followers can't have entries
// that it doesn't have. Uses the provided context for timeout control (the
// round-based CatchUp algorithm passes a round-scoped context).
func (sc *SplitController) waitForChildCommitOffset(ctx context.Context, childId int64, targetOffset int64) error {
	return backoff.RetryNotify(func() error {
		childMeta, err := sc.loadShardMeta(childId)
		if err != nil {
			return err
		}
		if childMeta == nil || childMeta.Leader == nil {
			return errors.Errorf("child shard %d has no leader", childId)
		}

		resp, err := sc.rpcProvider.GetStatus(ctx, childMeta.Leader, &proto.GetStatusRequest{
			Shard: childId,
		})
		if err != nil {
			return err
		}
		if resp.CommitOffset < targetOffset {
			return errors.Errorf("child %d leader commit offset %d, target %d", childId, resp.CommitOffset, targetOffset)
		}

		applied := 1
		majority := quorum.Majority(len(childMeta.Ensemble))
		for _, member := range childMeta.Ensemble {
			if applied == majority {
				break
			}
			if member.GetNameOrDefault() == childMeta.Leader.GetNameOrDefault() {
				continue
			}
			status, err := sc.rpcProvider.GetStatus(ctx, member, &proto.GetStatusRequest{Shard: childId})
			if err == nil && status.CommitOffset >= targetOffset {
				applied++
			}
		}
		if applied < majority {
			return errors.Errorf("%d of the %d members of child %d reached commit offset %d",
				applied, len(childMeta.Ensemble), childId, targetOffset)
		}

		sc.logger.Info("Child reached target commit offset",
			slog.Int64("child-shard", childId),
			slog.Int64("target", targetOffset),
			slog.Int("members", applied),
		)
		return nil
	}, oxiatime.NewBackOff(ctx), func(err error, duration time.Duration) {
		sc.logger.Debug("Waiting for child commit offset",
			slog.Int64("child-shard", childId),
			slog.Int64("target-offset", targetOffset),
			slog.Any("error", err),
			slog.Duration("retry-after", duration),
		)
	})
}

// reelectChild fences the child ensemble with a new term and re-elects the
// same leader. This establishes a clean term independent of the parent.
func (sc *SplitController) reelectChild(ctx context.Context, childId int64) error {
	childMeta, err := sc.loadShardMeta(childId)
	if err != nil {
		return err
	}
	if childMeta == nil {
		return errors.Errorf("child shard %d not found", childId)
	}
	if childMeta.Leader == nil {
		return errors.Errorf("child shard %d has no leader", childId)
	}

	// The child database inherited the parent's enabled features through the
	// snapshot, so the clean term must carry a negotiated feature set that
	// covers them: the child leader refuses to lead otherwise. The features
	// that an earlier attempt found already enabled on the child are pinned
	// as well (see checkChildFeatures).
	negotiatedFeatures := feature.Union(
		feature.Negotiate(sc.supportedFeaturesSupplier(childMeta.Ensemble), len(childMeta.Ensemble)),
		sc.requiredFeatures[childId])

	// Record the new term before fencing with it, so that every attempt uses
	// a higher term: if an attempt fails after the leader started leading in
	// its term, the leader rejects both NewTerm and BecomeLeader for that same
	// term. The leader and the status of the child do not change.
	newTerm := childMeta.Term + 1
	if err := sc.updateChildMeta(childId, func(meta *proto.ShardMetadata) {
		meta.Term = newTerm
	}); err != nil {
		return err
	}

	termOptions, err := sc.metadata.GetNamespaceTermOptions(sc.namespace)
	if err != nil {
		return err
	}
	termOptions.Features = negotiatedFeatures
	headEntries, enabledFeatures, err := sc.fenceEnsemble(ctx, childId, newTerm, childMeta.Ensemble, termOptions)
	if err != nil {
		return err
	}
	if err = sc.checkChildFeatures(childId, negotiatedFeatures, enabledFeatures, headEntries); err != nil {
		return err
	}

	// Re-elect the same leader (the node already has the data).
	newLeader := childMeta.Leader

	// Build follower map
	followerMap := make(map[string]*proto.EntryId)
	for server, entry := range headEntries {
		if server.GetNameOrDefault() != newLeader.GetNameOrDefault() {
			followerMap[server.GetInternal()] = entry
		}
	}

	// Not bounded by the rpc timeout: a follower of the child that misses its
	// data, e.g. one that was down while the others observed the parent, only
	// gets it from a snapshot of the leader. A leader with entries left to
	// commit through such followers, e.g. entries it wrote in the term of an
	// earlier attempt, only returns once one of them installed the snapshot,
	// which takes as long as the child is big. An attempt that gave up before
	// then would only make the next one start over: fencing the child in a new
	// term aborts the installation. A leader that goes away still fails the call.
	_, err = sc.rpcProvider.BecomeLeader(ctx, newLeader, &proto.BecomeLeaderRequest{
		Namespace:         sc.namespace,
		Shard:             childId,
		Term:              newTerm,
		ReplicationFactor: uint32(len(childMeta.Ensemble)),
		FollowerMaps:      followerMap,
		FeaturesSupported: negotiatedFeatures,
	})
	if err != nil {
		return errors.Wrapf(err, "BecomeLeader failed for child %d", childId)
	}

	sc.logger.Info("Child re-elected in clean term",
		slog.Int64("child-shard", childId),
		slog.Any("leader", newLeader),
		slog.Int64("term", newTerm),
	)

	return nil
}

// checkChildFeatures validates the features pinned by the clean term of a
// child once its ensemble is fenced, as Election.checkNegotiatedFeatures does
// for a leader election. A member counts as not supporting any feature until
// it completes its handshake with this coordinator, e.g. while it is down
// after a coordinator restart, so the features negotiated over the ensemble
// can miss the ones already enabled on the child.
func (sc *SplitController) checkChildFeatures(childId int64, negotiated []proto.Feature, enabled []proto.Feature,
	fenced map[*proto.DataServerIdentity]*proto.EntryId) error {
	// The pinned features, and the ones already enabled on the child, must be
	// supported by every member that takes part in the term: an old data
	// server accepts a term that pins features it doesn't support, and would
	// apply the child's entries with different semantics. The child stays
	// without a leader until the offending nodes are replaced.
	participants := make([]*proto.DataServerIdentity, 0, len(fenced))
	for dataServer := range fenced {
		participants = append(participants, dataServer)
	}
	supported := feature.Negotiate(sc.supportedFeaturesSupplier(participants), len(participants))
	if missing := feature.Missing(feature.Union(negotiated, enabled), supported); len(missing) > 0 {
		return errors.Wrapf(constant.ErrUnsupportedFeatures,
			"the ensemble of child shard %d does not support features %v already enabled on it", childId, missing)
	}

	// The members that did not take part are checked when they join the term,
	// and a feature enabled on the child can never be disabled again: pin the
	// enabled features even if those members' support is unknown, instead of
	// failing every attempt until they are back.
	if missing := feature.Missing(enabled, negotiated); len(missing) > 0 {
		sc.requiredFeatures[childId] = feature.Union(sc.requiredFeatures[childId], enabled)
		return fmt.Errorf("%w: features %v are already enabled on child shard %d",
			errs.ErrShardFeaturesChanged, missing, childId)
	}
	return nil
}

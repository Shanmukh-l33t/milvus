// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package meta

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/broker"
	memkv "github.com/milvus-io/milvus/internal/kv/mem"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	datacoordkv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type recoveryTestMetaKV struct {
	memkv.MemoryKV
}

func (mm *recoveryTestMetaKV) WalkWithPrefix(ctx context.Context, prefix string, paginationSize int, fn func([]byte, []byte) error) error {
	keys, values, err := mm.LoadWithPrefix(context.TODO(), prefix)
	if err != nil {
		return err
	}
	for i, key := range keys {
		if err := fn([]byte(key), []byte(values[i])); err != nil {
			return err
		}
	}
	return nil
}

func (mm *recoveryTestMetaKV) GetPath(key string) string { panic("implement me") }

func (mm *recoveryTestMetaKV) Watch(ctx context.Context, key string) clientv3.WatchChan {
	panic("implement me")
}

func (mm *recoveryTestMetaKV) WatchWithPrefix(ctx context.Context, key string) clientv3.WatchChan {
	panic("implement me")
}

func (mm *recoveryTestMetaKV) WatchWithRevision(ctx context.Context, key string, revision int64) clientv3.WatchChan {
	panic("implement me")
}

func (mm *recoveryTestMetaKV) CompareVersionAndSwap(ctx context.Context, key string, version int64, target string) (bool, error) {
	panic("implement me")
}

var _ kv.MetaKv = &recoveryTestMetaKV{}

func recoveryTestNoDomainMetas(context.Context, []int64) (SegmentIndexCatalog, CompactionProtection, error) {
	return nil, nil, nil
}

func bootRecoveryTestMeta(t *testing.T, catalog metastore.GenericCatalog) *Meta {
	t.Helper()
	store := metacache.NewMetaStore(catalog)
	store.PutCollection(&CollectionInfo{ID: 100, Schema: &schemapb.CollectionSchema{Version: 1}})
	m, err := NewMeta(context.Background(), catalog, nil, store, broker.NewMockBroker(t), recoveryTestNoDomainMetas)
	require.NoError(t, err)
	t.Cleanup(m.CloseManifestCommitExecutor)
	return m
}

// A restart after a partial ordered-fallback compaction mutation must keep the
// task recoverable and let a retry finish the remaining input retirements
// without rewriting the already published output.
func TestRecoverPartiallyPublishedCompactionMutation(t *testing.T) {
	paramtable.Init()
	previous := Params.DataCoordCfg.SegmentChangeEnabled.SwapTempValue("false")
	t.Cleanup(func() { Params.DataCoordCfg.SegmentChangeEnabled.SwapTempValue(previous) })

	ctx := context.Background()
	catalog := datacoordkv.NewCatalog(&recoveryTestMetaKV{MemoryKV: *memkv.NewMemoryKV()}, "")
	mt := bootRecoveryTestMeta(t, catalog)

	for _, info := range []*datapb.SegmentInfo{
		{
			ID: 1, CollectionID: 100, PartitionID: 10, InsertChannel: "ch-1", NumOfRows: 50,
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
			Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 1}}}},
		},
		{
			ID: 2, CollectionID: 100, PartitionID: 10, InsertChannel: "ch-1", NumOfRows: 50,
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
			Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 2}}}},
		},
	} {
		require.NoError(t, mt.AddSegment(ctx, NewSegmentInfo(info)))
	}

	task := &datapb.CompactionTask{
		PlanID: 77, TriggerID: 100, CollectionID: 100, PartitionID: 10, Channel: "ch-1",
		Type: datapb.CompactionType_MixCompaction, State: datapb.CompactionTaskState_executing,
		NodeID: 7, InputSegments: []int64{1, 2},
		Schema:                 &schemapb.CollectionSchema{Version: 1},
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 3, End: 3},
		StartTime:              45, CreateTs: 123,
	}
	result := &datapb.CompactionPlanResult{
		PlanID: 77, State: datapb.CompactionTaskState_completed,
		Segments: []*datapb.CompactionSegment{{
			SegmentID: 3, NumOfRows: 100,
			InsertLogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 3, EntriesNum: 100}}}},
		}},
	}
	require.NoError(t, catalog.Update(ctx, metastore.SaveCompactionTask(task)))

	// Force the ordered multi-transaction fallback, then fail the batch that
	// would retire the second input. The output and the first retirement stay
	// persisted while the task remains pre-meta_saved.
	limit := mockey.Mock((*memkv.MemoryKV).MaxTxnOps).Return(1).Build()
	defer limit.UnPatch()
	fail := true
	saves := 0
	var originalMultiSave func(*memkv.MemoryKV, context.Context, map[string]string) error
	patch := mockey.Mock((*memkv.MemoryKV).MultiSave).Origin(&originalMultiSave).To(
		func(kv *memkv.MemoryKV, ctx context.Context, kvs map[string]string) error {
			saves++
			if fail && saves == 4 {
				return merr.WrapErrServiceUnavailableMsg("injected compaction retirement failure")
			}
			return originalMultiSave(kv, ctx, kvs)
		}).Build()
	defer patch.UnPatch()

	_, err := mt.CompleteCompactionMutation(ctx, task, result)
	require.Error(t, err)

	persistedByID := listRecoveryTestSegments(t, ctx, catalog)
	require.Equal(t, commonpb.SegmentState_Dropped, persistedByID[1].GetState())
	require.True(t, persistedByID[1].GetCompacted())
	require.Equal(t, commonpb.SegmentState_Flushed, persistedByID[2].GetState())
	require.False(t, persistedByID[2].GetCompacted())
	require.NotNil(t, persistedByID[3])
	require.Equal(t, []int64{1, 2}, persistedByID[3].GetCompactionFrom())

	// A later valid update to the published output must survive the retry.
	later := proto.CloneOf(persistedByID[3])
	later.IsSorted = true
	require.NoError(t, catalog.Update(ctx, metastore.UpdateSegment(later)))
	fail = false

	// Restart: reload segment metadata from the persisted KV state.
	reloaded := bootRecoveryTestMeta(t, catalog)
	require.Equal(t, commonpb.SegmentState_Dropped, reloaded.GetSegment(ctx, 1).GetState())
	require.Equal(t, commonpb.SegmentState_Flushed, reloaded.GetSegment(ctx, 2).GetState())

	// Recovery admission must keep the partially retired task recoverable.
	require.NoError(t, reloaded.ValidateSegmentStateBeforeCompleteCompactionMutation(task))

	// Fault removed: the retry completes the remaining retirement.
	segments, err := reloaded.CompleteCompactionMutation(ctx, task, result)
	require.NoError(t, err)
	require.Len(t, segments, 1)
	require.Equal(t, int64(3), segments[0].GetID())
	require.True(t, segments[0].GetIsSorted(), "the published output must not be rewritten")
	require.Equal(t, commonpb.SegmentState_Dropped, reloaded.GetSegment(ctx, 2).GetState())
	require.True(t, reloaded.GetSegment(ctx, 2).GetCompacted())

	persistedByID = listRecoveryTestSegments(t, ctx, catalog)
	require.Equal(t, commonpb.SegmentState_Dropped, persistedByID[1].GetState())
	require.True(t, persistedByID[1].GetCompacted())
	require.Equal(t, commonpb.SegmentState_Dropped, persistedByID[2].GetState())
	require.True(t, persistedByID[2].GetCompacted())
	require.True(t, persistedByID[3].GetIsSorted())

	// Further retries are idempotent and write nothing.
	before := reloaded.GetSegment(ctx, 1).GetDroppedAt()
	segments, err = reloaded.CompleteCompactionMutation(ctx, task, result)
	require.NoError(t, err)
	require.Len(t, segments, 1)
	require.True(t, segments[0].GetIsSorted())
	require.Equal(t, before, reloaded.GetSegment(ctx, 1).GetDroppedAt())
}

func listRecoveryTestSegments(t *testing.T, ctx context.Context, catalog metastore.GenericCatalog) map[int64]*datapb.SegmentInfo {
	t.Helper()
	persisted, err := metastore.ListSegments(ctx, catalog, 100, "")
	require.NoError(t, err)
	byID := make(map[int64]*datapb.SegmentInfo, len(persisted))
	for _, segment := range persisted {
		byID[segment.GetID()] = segment
	}
	return byID
}

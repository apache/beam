/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.beam.runners.dataflow.worker.windmill.state;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.KeyedGetDataRequest;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.KeyedGetDataResponse;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.SortedListEntry;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.SortedListRange;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.TagBag;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.TagMultimapEntry;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.TagMultimapFetchRequest;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.TagMultimapFetchResponse;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.TagMultimapUpdateRequest;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.TagSortedListDeleteRequest;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.TagSortedListFetchRequest;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.TagSortedListFetchResponse;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.TagSortedListInsertRequest;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.TagSortedListUpdateRequest;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.TagValue;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.TagValuePrefix;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.TagValuePrefixRequest;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.TagValuePrefixResponse;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.WatermarkHold;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.WorkItemCommitRequest;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * In-memory fake Windmill per-key state backend for deterministic traffic and randomized model
 * tests. Serves {@link KeyedGetDataRequest}s, applies {@link WorkItemCommitRequest}s, and records
 * all RPC traffic.
 */
@SuppressWarnings("nullness")
public final class InMemoryWindmillStateBackend {

  private static final long MIN_SORTED_TS = SortedListRange.getDefaultInstance().getStart();
  private static final long MAX_SORTED_TS = SortedListRange.getDefaultInstance().getLimit();

  /** Identifies a single (stateFamily, tag) cell within the simulated key. */
  public static final class CellKey {
    public final String stateFamily;
    public final ByteString tag;

    public CellKey(String stateFamily, ByteString tag) {
      this.stateFamily = stateFamily;
      this.tag = tag;
    }

    @Override
    public boolean equals(@Nullable Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof CellKey)) {
        return false;
      }
      CellKey other = (CellKey) o;
      return stateFamily.equals(other.stateFamily) && tag.equals(other.tag);
    }

    @Override
    public int hashCode() {
      return Objects.hash(stateFamily, tag);
    }

    @Override
    public String toString() {
      return stateFamily + ":" + tag.toStringUtf8();
    }
  }

  private final Map<CellKey, ByteString> values = new HashMap<>();
  private final Map<CellKey, List<ByteString>> bags = new HashMap<>();
  private final Map<CellKey, Long> holds = new HashMap<>();
  private final Map<CellKey, Map<ByteString, List<ByteString>>> multimaps = new HashMap<>();
  private final Map<CellKey, NavigableMap<Long, Map<Long, ByteString>>> sortedLists =
      new HashMap<>();

  private final List<KeyedGetDataRequest> recordedRequests = new ArrayList<>();
  private final List<WorkItemCommitRequest> recordedCommits = new ArrayList<>();
  private long maxBagElementsPerPage = Long.MAX_VALUE;

  public void setMaxBagElementsPerPage(long maxBagElementsPerPage) {
    this.maxBagElementsPerPage = maxBagElementsPerPage;
  }

  public WindmillStateReader newReader(ByteString key, long shardingKey, long workToken) {
    return WindmillStateReader.forTesting(this::fetch, key, shardingKey, workToken);
  }

  public List<KeyedGetDataRequest> getRecordedRequests() {
    return new ArrayList<>(recordedRequests);
  }

  public List<WorkItemCommitRequest> getRecordedCommits() {
    return new ArrayList<>(recordedCommits);
  }

  public void clearRecorded() {
    recordedRequests.clear();
    recordedCommits.clear();
  }

  public boolean isEmpty() {
    return values.isEmpty()
        && bags.isEmpty()
        && holds.isEmpty()
        && multimaps.isEmpty()
        && sortedLists.isEmpty();
  }

  public void clearAll() {
    values.clear();
    bags.clear();
    holds.clear();
    multimaps.clear();
    sortedLists.clear();
  }

  public Map<CellKey, ByteString> getValues() {
    return Collections.unmodifiableMap(values);
  }

  public Map<CellKey, List<ByteString>> getBags() {
    return Collections.unmodifiableMap(bags);
  }

  public Map<CellKey, Long> getHolds() {
    return Collections.unmodifiableMap(holds);
  }

  public Map<CellKey, Map<ByteString, List<ByteString>>> getMultimaps() {
    return Collections.unmodifiableMap(multimaps);
  }

  public Map<CellKey, NavigableMap<Long, Map<Long, ByteString>>> getSortedLists() {
    return Collections.unmodifiableMap(sortedLists);
  }

  public Optional<KeyedGetDataResponse> fetch(KeyedGetDataRequest request) {
    recordedRequests.add(request);
    KeyedGetDataResponse.Builder response =
        KeyedGetDataResponse.newBuilder()
            .setKey(request.getKey())
            .setShardingKey(request.getShardingKey());

    for (TagValue tv : request.getValuesToFetchList()) {
      CellKey key = new CellKey(tv.getStateFamily(), tv.getTag());
      ByteString data = values.get(key);
      TagValue.Builder out =
          response.addValuesBuilder().setTag(tv.getTag()).setStateFamily(tv.getStateFamily());
      if (data != null) {
        out.getValueBuilder().setData(data).setTimestamp(0L);
      } else {
        out.getValueBuilder().setData(ByteString.EMPTY).setTimestamp(0L);
      }
    }

    for (TagBag bagReq : request.getBagsToFetchList()) {
      CellKey key = new CellKey(bagReq.getStateFamily(), bagReq.getTag());
      List<ByteString> elems = bags.getOrDefault(key, Collections.emptyList());
      int start = bagReq.hasRequestPosition() ? (int) bagReq.getRequestPosition() : 0;
      TagBag.Builder out =
          response.addBagsBuilder().setTag(bagReq.getTag()).setStateFamily(bagReq.getStateFamily());
      if (bagReq.hasRequestPosition()) {
        out.setRequestPosition(bagReq.getRequestPosition());
      }
      int count = 0;
      int idx = start;
      while (idx < elems.size() && count < maxBagElementsPerPage) {
        out.addValues(elems.get(idx));
        idx++;
        count++;
      }
      if (idx < elems.size()) {
        out.setContinuationPosition(idx);
      }
    }

    for (WatermarkHold holdReq : request.getWatermarkHoldsToFetchList()) {
      CellKey key = new CellKey(holdReq.getStateFamily(), holdReq.getTag());
      WatermarkHold.Builder out =
          response
              .addWatermarkHoldsBuilder()
              .setTag(holdReq.getTag())
              .setStateFamily(holdReq.getStateFamily());
      Long ts = holds.get(key);
      if (ts != null) {
        out.addTimestamps(ts);
      }
    }

    for (TagValuePrefixRequest prefixReq : request.getTagValuePrefixesToFetchList()) {
      TagValuePrefixResponse.Builder out =
          response
              .addTagValuePrefixesBuilder()
              .setTagPrefix(prefixReq.getTagPrefix())
              .setStateFamily(prefixReq.getStateFamily());
      for (Map.Entry<CellKey, ByteString> entry : values.entrySet()) {
        if (entry.getKey().stateFamily.equals(prefixReq.getStateFamily())
            && entry.getKey().tag.startsWith(prefixReq.getTagPrefix())) {
          out.addTagValuesBuilder()
              .setTag(entry.getKey().tag)
              .setStateFamily(prefixReq.getStateFamily())
              .getValueBuilder()
              .setData(entry.getValue())
              .setTimestamp(0L);
        }
      }
    }

    for (TagMultimapFetchRequest mmReq : request.getMultimapsToFetchList()) {
      CellKey key = new CellKey(mmReq.getStateFamily(), mmReq.getTag());
      Map<ByteString, List<ByteString>> mm = multimaps.getOrDefault(key, Collections.emptyMap());
      TagMultimapFetchResponse.Builder out =
          response
              .addTagMultimapsBuilder()
              .setTag(mmReq.getTag())
              .setStateFamily(mmReq.getStateFamily());
      if (mmReq.getEntriesToFetchCount() > 0) {
        for (TagMultimapEntry entryReq : mmReq.getEntriesToFetchList()) {
          TagMultimapEntry.Builder entryOut =
              out.addEntriesBuilder().setEntryName(entryReq.getEntryName());
          List<ByteString> vals = mm.getOrDefault(entryReq.getEntryName(), Collections.emptyList());
          entryOut.addAllValues(vals);
        }
      } else {
        for (Map.Entry<ByteString, List<ByteString>> entry : mm.entrySet()) {
          TagMultimapEntry.Builder entryOut = out.addEntriesBuilder().setEntryName(entry.getKey());
          if (!mmReq.getFetchEntryNamesOnly()) {
            entryOut.addAllValues(entry.getValue());
          }
        }
      }
    }

    for (TagSortedListFetchRequest slReq : request.getSortedListsToFetchList()) {
      CellKey key = new CellKey(slReq.getStateFamily(), slReq.getTag());
      NavigableMap<Long, Map<Long, ByteString>> sl =
          sortedLists.getOrDefault(key, Collections.emptyNavigableMap());
      TagSortedListFetchResponse.Builder out =
          response
              .addTagSortedListsBuilder()
              .setTag(slReq.getTag())
              .setStateFamily(slReq.getStateFamily())
              .addAllFetchRanges(slReq.getFetchRangesList());
      for (SortedListRange range : slReq.getFetchRangesList()) {
        long start = range.hasStart() ? range.getStart() : MIN_SORTED_TS;
        long limit = range.hasLimit() ? range.getLimit() : MAX_SORTED_TS;
        if (start >= limit) {
          continue;
        }
        for (Map.Entry<Long, Map<Long, ByteString>> bucket :
            sl.subMap(start, true, limit, false).entrySet()) {
          for (Map.Entry<Long, ByteString> item : bucket.getValue().entrySet()) {
            out.addEntriesBuilder()
                .setSortKey(bucket.getKey())
                .setId(item.getKey())
                .setValue(item.getValue());
          }
        }
      }
    }

    return Optional.of(response.build());
  }

  public void applyCommit(WorkItemCommitRequest commit) {
    recordedCommits.add(commit);

    for (TagValuePrefix del : commit.getTagValuePrefixDeletesList()) {
      values
          .keySet()
          .removeIf(
              k ->
                  k.stateFamily.equals(del.getStateFamily())
                      && k.tag.startsWith(del.getTagPrefix()));
    }

    for (TagValue tv : commit.getValueUpdatesList()) {
      CellKey key = new CellKey(tv.getStateFamily(), tv.getTag());
      if (tv.hasValue() && tv.getValue().hasData() && !tv.getValue().getData().isEmpty()) {
        values.put(key, tv.getValue().getData());
      } else {
        values.remove(key);
      }
    }

    for (TagBag bag : commit.getBagUpdatesList()) {
      CellKey key = new CellKey(bag.getStateFamily(), bag.getTag());
      if (bag.getDeleteAll()) {
        bags.remove(key);
      }
      if (bag.getValuesCount() > 0) {
        bags.computeIfAbsent(key, unused -> new ArrayList<>()).addAll(bag.getValuesList());
      }
    }

    for (WatermarkHold hold : commit.getWatermarkHoldsList()) {
      CellKey key = new CellKey(hold.getStateFamily(), hold.getTag());
      if (hold.getReset()) {
        holds.remove(key);
      }
      for (long ts : hold.getTimestampsList()) {
        holds.merge(key, ts, Math::min);
      }
    }

    for (TagMultimapUpdateRequest mmReq : commit.getMultimapUpdatesList()) {
      CellKey key = new CellKey(mmReq.getStateFamily(), mmReq.getTag());
      if (mmReq.getDeleteAll()) {
        multimaps.remove(key);
      }
      if (mmReq.getUpdatesCount() > 0) {
        Map<ByteString, List<ByteString>> mm =
            multimaps.computeIfAbsent(key, unused -> new LinkedHashMap<>());
        for (TagMultimapEntry entry : mmReq.getUpdatesList()) {
          if (entry.getDeleteAll()) {
            mm.remove(entry.getEntryName());
          }
          if (entry.getValuesCount() > 0) {
            mm.computeIfAbsent(entry.getEntryName(), unused -> new ArrayList<>())
                .addAll(entry.getValuesList());
          }
        }
        if (mm.isEmpty()) {
          multimaps.remove(key);
        }
      }
    }

    for (TagSortedListUpdateRequest slReq : commit.getSortedListUpdatesList()) {
      CellKey key = new CellKey(slReq.getStateFamily(), slReq.getTag());
      NavigableMap<Long, Map<Long, ByteString>> sl = sortedLists.get(key);
      for (TagSortedListDeleteRequest del : slReq.getDeletesList()) {
        if (sl == null) {
          continue;
        }
        long start = del.getRange().hasStart() ? del.getRange().getStart() : MIN_SORTED_TS;
        long limit = del.getRange().hasLimit() ? del.getRange().getLimit() : MAX_SORTED_TS;
        if (start < limit) {
          Iterator<Long> it = sl.subMap(start, true, limit, false).keySet().iterator();
          while (it.hasNext()) {
            it.next();
            it.remove();
          }
        }
      }
      for (TagSortedListInsertRequest ins : slReq.getInsertsList()) {
        for (SortedListEntry entry : ins.getEntriesList()) {
          if (sl == null) {
            sl = new TreeMap<>();
            sortedLists.put(key, sl);
          }
          sl.computeIfAbsent(entry.getSortKey(), unused -> new LinkedHashMap<>())
              .put(entry.getId(), entry.getValue());
        }
      }
      if (sl != null && sl.isEmpty()) {
        sortedLists.remove(key);
      }
    }
  }

  /** Returns the human-readable tag names fetched in a single {@link KeyedGetDataRequest}. */
  public static List<String> fetchedTagNames(KeyedGetDataRequest req) {
    List<String> tags = new ArrayList<>();
    for (TagValue tv : req.getValuesToFetchList()) {
      tags.add("V:" + tv.getTag().toStringUtf8());
    }
    for (TagBag b : req.getBagsToFetchList()) {
      tags.add("B:" + b.getTag().toStringUtf8());
    }
    for (WatermarkHold h : req.getWatermarkHoldsToFetchList()) {
      tags.add("H:" + h.getTag().toStringUtf8());
    }
    for (TagValuePrefixRequest p : req.getTagValuePrefixesToFetchList()) {
      tags.add("VP:" + p.getTagPrefix().toStringUtf8());
    }
    for (TagMultimapFetchRequest m : req.getMultimapsToFetchList()) {
      tags.add("M:" + m.getTag().toStringUtf8());
    }
    for (TagSortedListFetchRequest s : req.getSortedListsToFetchList()) {
      tags.add("SL:" + s.getTag().toStringUtf8());
    }
    Collections.sort(tags);
    return tags;
  }

  /** Counts total state mutations (excluding output timers) in a commit. */
  public static int countStateMutations(WorkItemCommitRequest commit) {
    int count = 0;
    count += commit.getValueUpdatesCount();
    for (TagBag b : commit.getBagUpdatesList()) {
      if (b.getDeleteAll()) {
        count++;
      }
      if (b.getValuesCount() > 0) {
        count++;
      }
    }
    for (WatermarkHold h : commit.getWatermarkHoldsList()) {
      if (h.getReset()) {
        count++;
      }
      if (h.getTimestampsCount() > 0) {
        count++;
      }
    }
    count += commit.getMultimapUpdatesCount();
    count += commit.getSortedListUpdatesCount();
    count += commit.getTagValuePrefixDeletesCount();
    return count;
  }
}

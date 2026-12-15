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
package org.apache.beam.sdk.io.jms;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.Session;
import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import org.apache.beam.sdk.io.UnboundedSource;
import org.apache.beam.sdk.io.jms.JmsIO.AcknowledgeMode;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Checkpoint for an unbounded JMS source. Consists of the JMS messages waiting to be acknowledged
 * and oldest pending message timestamp.
 */
class JmsCheckpointMark implements UnboundedSource.CheckpointMark, Serializable {

  // Pinned to the value computed for this class before the id field was added, so checkpoints
  // written by older versions (including #41013's readerId/sequence) can still be restored.
  private static final long serialVersionUID = -275230511397134772L;

  private static final Logger LOG = LoggerFactory.getLogger(JmsCheckpointMark.class);

  /**
   * Live checkpoints of this JVM that still hold unacknowledged messages, by id. The messages,
   * consumer and session of a checkpoint are transient, so a runner that serializes and restores
   * the mark (or recreates the reader) would otherwise lose them and never acknowledge. A restored
   * mark uses this registry to find the live checkpoint with the same id and finalize that one. To
   * bound memory, at most 10,000 checkpoints are kept and those not finalized within an hour are
   * dropped; the broker redelivers their messages.
   */
  private static final Cache<String, JmsCheckpointMark> LIVE_CHECKPOINTS =
      CacheBuilder.newBuilder().maximumSize(10_000).expireAfterWrite(1, TimeUnit.HOURS).build();

  // May be null when restored from a checkpoint written by a version without this field.
  private final @Nullable String id = UUID.randomUUID().toString();
  private Instant oldestMessageTimestamp;
  private transient @Nullable List<Message> messages;
  private transient int messageCount;
  private transient @Nullable MessageConsumer consumer;
  private transient @Nullable Session session;
  private transient @Nullable AtomicInteger activeCheckpoints;
  private transient boolean restored;

  private JmsCheckpointMark(
      Instant oldestMessageTimestamp,
      @Nullable List<Message> messages,
      int messageCount,
      @Nullable MessageConsumer consumer,
      @Nullable Session session,
      @Nullable AtomicInteger activeCheckpoints) {
    this.oldestMessageTimestamp = oldestMessageTimestamp;
    this.messages = messages;
    this.messageCount = messageCount;
    this.consumer = consumer;
    this.session = session;
    this.activeCheckpoints = activeCheckpoints;
  }

  /**
   * Acknowledge all outstanding messages of this checkpoint, at most once. A restored copy looks up
   * and finalizes the matching live checkpoint if it is still registered in this JVM.
   */
  @Override
  @SuppressWarnings("ReferenceEquality") // live must be a different instance, not an equal one
  public synchronized void finalizeCheckpoint() {
    if (id != null) {
      // Atomic, so only one copy of this checkpoint ever finalizes the live one.
      JmsCheckpointMark live = LIVE_CHECKPOINTS.asMap().remove(id);
      if (live != null && live != this) {
        // This is a restored copy whose state lives in another instance.
        live.finalizeCheckpoint();
        return;
      }
    }
    if (messages == null && consumer == null && session == null && activeCheckpoints == null) {
      // Nothing to acknowledge or release, e.g. a restored copy that was already finalized.
      LOG.debug(
          "Finalized checkpoint {}{}: nothing to acknowledge",
          this,
          restored ? " (restored copy)" : "");
      return;
    }
    int acknowledged = 0;
    try {
      if (messages != null) {
        for (Message message : messages) {
          message.acknowledge();
        }
        messages = null;
        acknowledged = messageCount;
      }
    } catch (JMSException e) {
      // The effect of this is message not get acknowledged and thus will be redelivered. It is
      // not fatal, so we just raise error log. Similar below.
      LOG.error(
          "Failed to acknowledge the messages of checkpoint {}. Will redeliver and might cause"
              + " duplication.",
          this,
          e);
    }

    // session is closed after message acknowledged otherwise other consumer may receive duplicate
    // messages.
    if (consumer != null) {
      try {
        consumer.close();
        consumer = null;
      } catch (JMSException e) {
        LOG.info("Error closing JMS consumer. It may have already been closed.");
      }
    }

    // session needs to be closed after message acknowledged because the latter needs session remain
    // active.
    if (session != null) {
      try {
        session.close();
        session = null;
      } catch (JMSException e) {
        LOG.info("Error closing JMS session. It may have already been closed.");
      }
    }

    if (activeCheckpoints != null) {
      activeCheckpoints.decrementAndGet();
      activeCheckpoints = null;
    }
    LOG.debug(
        "Finalized checkpoint {}{}: acknowledged {} message(s)",
        this,
        restored ? " (restored copy)" : "",
        acknowledged);
  }

  private void registerLive() {
    LIVE_CHECKPOINTS.put(Objects.requireNonNull(id), this);
  }

  @VisibleForTesting
  static long liveCheckpointCount() {
    return LIVE_CHECKPOINTS.size();
  }

  @VisibleForTesting
  synchronized @Nullable List<Message> getMessages() {
    return messages;
  }

  /** Number of messages read for this checkpoint, still to be acknowledged. */
  synchronized int getMessageCount() {
    return messages == null ? 0 : messageCount;
  }

  @VisibleForTesting
  @Nullable Session getSession() {
    return session;
  }

  @VisibleForTesting
  @Nullable MessageConsumer getConsumer() {
    return consumer;
  }

  // set an empty list to messages when deserialize
  private void readObject(java.io.ObjectInputStream stream)
      throws IOException, ClassNotFoundException {
    stream.defaultReadObject();
    messages = null;
    session = null;
    consumer = null;
    restored = true;
  }

  @Override
  public boolean equals(@Nullable Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof JmsCheckpointMark)) {
      return false;
    }
    JmsCheckpointMark that = (JmsCheckpointMark) o;
    // The id is random and only used to find the live checkpoint, so it is not part of equality.
    return oldestMessageTimestamp.equals(that.oldestMessageTimestamp);
  }

  @Override
  public int hashCode() {
    return Objects.hash(oldestMessageTimestamp);
  }

  @Override
  public String toString() {
    return id == null ? "<from an older version>" : shortId(id);
  }

  static String shortId(String id) {
    return id.substring(0, Math.min(8, id.length()));
  }

  static Preparer newPreparer(AcknowledgeMode acknowledgeMode) {
    return new Preparer(acknowledgeMode);
  }

  /**
   * A class preparing the immutable checkpoint. It is mutable so that new messages can be added.
   */
  static class Preparer {
    private Instant oldestMessageTimestamp = Instant.now();
    private transient List<Message> messages = new ArrayList<>();
    private int messageCount;
    private final AcknowledgeMode acknowledgeMode;
    private final String readerId = UUID.randomUUID().toString();

    @VisibleForTesting transient boolean discarded = false;

    @VisibleForTesting final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

    private Preparer(AcknowledgeMode acknowledgeMode) {
      this.acknowledgeMode = acknowledgeMode;
    }

    /** Id of the reader, used for diagnostic logs. */
    String getReaderId() {
      return readerId;
    }

    void add(Message message) throws JMSException {
      lock.writeLock().lock();
      try {
        if (discarded) {
          throw new IllegalStateException(
              String.format(
                  "Attempting to add message %s to checkpoint that is discarded.", message));
        }
        Instant currentMessageTimestamp = new Instant(message.getJMSTimestamp());
        if (currentMessageTimestamp.isBefore(oldestMessageTimestamp)) {
          oldestMessageTimestamp = currentMessageTimestamp;
        }
        messageCount++;
        if (acknowledgeMode == AcknowledgeMode.INDIVIDUAL_ACKNOWLEDGE) {
          messages.add(message);
        } else {
          // Jms spec will implicitly acknowledge _all_ messaged already received by the same
          // session if one message in this session is being acknowledged. Only need to ack
          // last seen one.
          if (messages.isEmpty()) {
            messages.add(message);
          } else {
            messages.set(0, message);
          }
        }
      } finally {
        lock.writeLock().unlock();
      }
    }

    Instant getOldestMessageTimestamp() {
      lock.readLock().lock();
      try {
        return this.oldestMessageTimestamp;
      } finally {
        lock.readLock().unlock();
      }
    }

    void discard() {
      lock.writeLock().lock();
      try {
        messages.clear();
        messageCount = 0;
        this.discarded = true;
      } finally {
        lock.writeLock().unlock();
      }
    }

    /**
     * Create a new checkpoint mark based on the current preparer. This will reset the messages held
     * by the preparer. If AcknowledgeMode is CLIENT_ACKNOWLEDGE, the owner of the preparer is
     * responsible to create a new Jms session after this call.
     */
    JmsCheckpointMark newCheckpoint(
        @Nullable MessageConsumer consumer,
        @Nullable Session session,
        @Nullable AcknowledgeMode acknowledgeMode,
        @Nullable AtomicInteger activeCheckpoints) {
      JmsCheckpointMark checkpointMark;
      lock.writeLock().lock();
      try {
        if (discarded) {
          messages.clear();
          checkpointMark = this.emptyCheckpoint();
        } else {
          List<Message> messagesCopy = null;
          MessageConsumer consumerToPass = null;
          Session sessionToPass = null;
          if (!messages.isEmpty()) {
            messagesCopy = new ArrayList<>(messages);
          }
          if (acknowledgeMode == AcknowledgeMode.CLIENT_ACKNOWLEDGE) {
            consumerToPass = consumer;
            sessionToPass = session;
          }
          checkpointMark =
              new JmsCheckpointMark(
                  oldestMessageTimestamp,
                  messagesCopy,
                  messageCount,
                  consumerToPass,
                  sessionToPass,
                  activeCheckpoints);
          messages.clear();
          messageCount = 0;
          oldestMessageTimestamp = Instant.now();
          if (messagesCopy != null) {
            checkpointMark.registerLive();
          }
          if (activeCheckpoints != null) {
            activeCheckpoints.incrementAndGet();
          }
        }
      } finally {
        lock.writeLock().unlock();
      }
      return checkpointMark;
    }

    JmsCheckpointMark emptyCheckpoint() {
      return new JmsCheckpointMark(oldestMessageTimestamp, null, 0, null, null, null);
    }

    boolean isEmpty() {
      return messages.isEmpty();
    }
  }
}

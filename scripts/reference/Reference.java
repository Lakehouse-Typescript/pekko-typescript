import com.typesafe.config.ConfigFactory;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.pekko.actor.typed.*;
import org.apache.pekko.actor.typed.javadsl.Behaviors;
import org.apache.pekko.cluster.sharding.typed.HashCodeMessageExtractor;
import org.apache.pekko.persistence.typed.*;
import org.apache.pekko.persistence.typed.javadsl.*;

public class Reference {
  static void record(String value) {
    System.out.println("TRACE " + value);
  }

  static Behavior<String> counter(int n) {
    return Behaviors.receive(String.class)
        .onMessage(String.class, message -> {
          if (message.equals("stop")) return Behaviors.stopped();
          if (message.equals("fail")) throw new IllegalStateException("fail");
          int value = n + Integer.parseInt(message);
          record("n=" + value);
          return counter(value);
        })
        .onSignal(PreRestart.class, s -> { record("restart"); return Behaviors.same(); })
        .onSignal(PostStop.class, s -> { record("stop"); return Behaviors.same(); })
        .build();
  }

  static class Ledger extends EventSourcedBehavior<List<Integer>, Integer, Integer> {
    Ledger() { super(PersistenceId.ofUniqueId("ledger")); }
    public Integer emptyState() { return 0; }
    public CommandHandler<List<Integer>, Integer, Integer> commandHandler() {
      return (state, batch) -> batch.isEmpty()
          ? Effect().stop()
          : Effect().persist(batch).thenRun((Integer total) -> record("committed=" + total));
    }
    public EventHandler<Integer, Integer> eventHandler() { return Integer::sum; }
    public boolean shouldSnapshot(Integer state, Integer event, long seq) {
      record("check=" + seq + "/" + state);
      return state == 5;
    }
    public SignalHandler<Integer> signalHandler() {
      return newSignalHandlerBuilder()
          .onSignal(RecoveryCompleted.instance(), state -> record("recovered=" + state))
          .onSignal(SnapshotCompleted.class, (state, s) -> record("snapshot=" + state))
          .onSignal(SnapshotFailed.class, (state, s) -> record("failed=" + state))
          .build();
    }
  }

  public static void main(String[] args) throws Exception {
    var config = ConfigFactory.parseString(
      "pekko.persistence.journal.plugin=\"pekko.persistence.journal.inmem\"\n" +
      "pekko.persistence.snapshot-store.plugin=\"pekko.persistence.snapshot-store.local\"\n" +
      "pekko.loglevel=OFF").withFallback(ConfigFactory.load());
    for (SupervisorStrategy strategy : List.of(SupervisorStrategy.restart(), SupervisorStrategy.resume(), SupervisorStrategy.stop())) {
      Behavior<String> base = Behaviors.setup(ctx -> {record("setup"); return counter(0);});
      var system = ActorSystem.create(Behaviors.supervise(base).onFailure(strategy), "counter", config);
      for (String input : args[0].split(",")) system.tell(input);
      system.getWhenTerminated().toCompletableFuture().get(15, TimeUnit.SECONDS);
    }
    var ledger = ActorSystem.create(new Ledger(), "ledger", config);
    ledger.tell(List.of(2,3,4));
    ledger.tell(List.of(-2));
    ledger.tell(List.of());
    ledger.getWhenTerminated().toCompletableFuture().get(15, TimeUnit.SECONDS);
    var extractor = new HashCodeMessageExtractor<Object>(101);
    for (int i=1; i<args.length; i++) record("shard=" + extractor.shardId(args[i]));
  }
}


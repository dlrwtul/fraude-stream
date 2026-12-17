package fraud;

import com.espertech.esper.common.client.EPCompiled;
import com.espertech.esper.common.client.configuration.Configuration;
import com.espertech.esper.compiler.client.CompilerArguments;
import com.espertech.esper.compiler.client.EPCompilerProvider;
import com.espertech.esper.runtime.client.EPDeployment;
import com.espertech.esper.runtime.client.EPRuntime;
import com.espertech.esper.runtime.client.EPRuntimeProvider;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

// small wrapper around Esper: give it EPL rules and transactions, it returns alerts
public class EsperEngine {
    private final Configuration config;
    private final EPRuntime runtime;
    private final Map<Integer, String> deployments = new HashMap<>();   // rule id -> Esper deployment id
    private final Map<String, Long> lastSent = new HashMap<>();         // to avoid repeating an alert
    private final List<Alert> pending = new ArrayList<>();
    private long maxTime = 0;

    public EsperEngine(String name) {
        config = new Configuration();
        config.getCommon().addEventType(Transaction.class);
        // the clock comes from the data (field ts), not from the computer
        config.getRuntime().getThreading().setInternalTimerEnabled(false);
        runtime = EPRuntimeProvider.getRuntime(name, config);
    }

    public void deploy(int ruleId, String ruleName, String epl) throws Exception {
        remove(ruleId);
        EPCompiled compiled = EPCompilerProvider.getCompiler()
                .compile("@name('r') " + epl, new CompilerArguments(config));
        EPDeployment deployment = runtime.getDeploymentService().deploy(compiled);
        runtime.getDeploymentService().getStatement(deployment.getDeploymentId(), "r").addListener(
            (newData, oldData, statement, rt) -> {
                if (newData == null) return;
                for (var event : newData) {
                    String card = (String) event.get("cardId");
                    boolean hasTs = Arrays.asList(event.getEventType().getPropertyNames()).contains("ts");
                    long ts = hasTs ? ((Number) event.get("ts")).longValue() : maxTime;
                    String key = ruleName + "|" + card;
                    Long previous = lastSent.get(key);
                    // a burst repeats its result at every payment: one alert per minute is enough
                    if (previous == null || ts - previous >= 60_000) {
                        lastSent.put(key, ts);
                        pending.add(new Alert(card, "esper:" + ruleName, "règle EPL", ts));
                    }
                }
            });
        deployments.put(ruleId, deployment.getDeploymentId());
    }

    public void remove(int ruleId) throws Exception {
        String id = deployments.remove(ruleId);
        if (id != null) runtime.getDeploymentService().undeploy(id);
    }

    public List<Alert> process(Transaction t) {
        maxTime = Math.max(maxTime, t.ts);
        runtime.getEventService().advanceTime(maxTime);
        runtime.getEventService().sendEventBean(t, "Transaction");
        List<Alert> result = new ArrayList<>(pending);
        pending.clear();
        return result;
    }

    public void close() {
        runtime.destroy();
    }
}

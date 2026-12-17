package fraude;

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

// petit habillage autour d'Esper : on lui donne des règles EPL, des transactions, il rend des alertes
public class EsperMoteur {
    private final Configuration config;
    private final EPRuntime runtime;
    private final Map<Integer, String> deploiements = new HashMap<>();   // n° de règle -> déploiement Esper
    private final Map<String, Long> dernierEnvoi = new HashMap<>();       // pour ne pas répéter une alerte
    private final List<Alert> tampon = new ArrayList<>();
    private long tempsMax = 0;

    public EsperMoteur(String nom) {
        config = new Configuration();
        config.getCommon().addEventType(Transaction.class);
        // l'horloge vient des données (le champ ts), pas de l'ordinateur
        config.getRuntime().getThreading().setInternalTimerEnabled(false);
        runtime = EPRuntimeProvider.getRuntime(nom, config);
    }

    public void deployer(int idRegle, String nomRegle, String epl) throws Exception {
        retirer(idRegle);
        EPCompiled compiled = EPCompilerProvider.getCompiler()
                .compile("@name('r') " + epl, new CompilerArguments(config));
        EPDeployment dep = runtime.getDeploymentService().deploy(compiled);
        runtime.getDeploymentService().getStatement(dep.getDeploymentId(), "r").addListener(
            (newData, oldData, stmt, rt) -> {
                if (newData == null) return;
                for (var e : newData) {
                    String carte = (String) e.get("cardId");
                    boolean aTs = Arrays.asList(e.getEventType().getPropertyNames()).contains("ts");
                    long ts = aTs ? ((Number) e.get("ts")).longValue() : tempsMax;
                    String cle = nomRegle + "|" + carte;
                    Long dernier = dernierEnvoi.get(cle);
                    // une rafale répète le résultat à chaque paiement : une alerte par minute suffit
                    if (dernier == null || ts - dernier >= 60_000) {
                        dernierEnvoi.put(cle, ts);
                        tampon.add(new Alert(carte, "esper:" + nomRegle, "règle EPL", ts));
                    }
                }
            });
        deploiements.put(idRegle, dep.getDeploymentId());
    }

    public void retirer(int idRegle) throws Exception {
        String id = deploiements.remove(idRegle);
        if (id != null) runtime.getDeploymentService().undeploy(id);
    }

    public List<Alert> traiter(Transaction t) {
        tempsMax = Math.max(tempsMax, t.ts);
        runtime.getEventService().advanceTime(tempsMax);
        runtime.getEventService().sendEventBean(t, "Transaction");
        List<Alert> sortie = new ArrayList<>(tampon);
        tampon.clear();
        return sortie;
    }

    public void fermer() {
        runtime.destroy();
    }
}

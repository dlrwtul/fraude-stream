import com.yahoo.labs.samoa.instances.Attribute;
import com.yahoo.labs.samoa.instances.DenseInstance;
import com.yahoo.labs.samoa.instances.Instance;
import com.yahoo.labs.samoa.instances.Instances;
import com.yahoo.labs.samoa.instances.InstancesHeader;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import moa.classifiers.Classifier;
import moa.classifiers.meta.AdaptiveRandomForest;
import moa.classifiers.trees.HoeffdingTree;

// Lit les transactions sur l'entrée standard (une ligne JSON chacune).
// Pour chacune : calcul des features, test du modèle, comptage, puis apprentissage.
public class MoaOnline {

    static class Payment {
        long time;
        String city;
        double amount;

        Payment(long time, String city, double amount) {
            this.time = time;
            this.city = city;
            this.amount = amount;
        }
    }

    static final String[] FEATURE_NAMES = {"amount", "hour", "count_60s", "cities_5min", "gap_s", "small_before"};
    static Map<String, List<Payment>> history = new HashMap<>();
    static Instances columns;

    // lit un champ dans une ligne JSON
    static String field(String line, String name) {
        Matcher m = Pattern.compile("\"" + name + "\"\\s*:\\s*\"?([^\",}]*)").matcher(line);
        return m.find() ? m.group(1) : "";
    }

    // les mêmes 6 chiffres que ml/features.py
    static double[] features(String card, long time, String city, double amount) {
        List<Payment> recent = new ArrayList<>();
        for (Payment p : history.getOrDefault(card, new ArrayList<>())) {
            if (time - p.time <= 300_000) recent.add(p);
        }

        int count60s = 1;
        int smallBefore = 0;
        Set<String> cities = new HashSet<>();
        cities.add(city);
        for (Payment p : recent) {
            long gap = time - p.time;
            if (gap <= 60_000) count60s++;
            if (gap <= 120_000 && p.amount < 500) smallBefore = 1;
            cities.add(p.city);
        }

        double gapSeconds = 300;
        if (!recent.isEmpty()) {
            gapSeconds = (time - recent.get(recent.size() - 1).time) / 1000.0;
        }
        int hour = (int) ((time / 3_600_000L) % 24);

        recent.add(new Payment(time, city, amount));
        history.put(card, recent);

        return new double[]{amount, hour, count60s, cities.size(), gapSeconds, smallBefore};
    }

    // 6 colonnes numériques + la classe (0 = normale, 1 = fraude)
    static void describeColumns() {
        List<Attribute> list = new ArrayList<>();
        for (String name : FEATURE_NAMES) list.add(new Attribute(name));
        list.add(new Attribute("class", Arrays.asList("0", "1")));
        columns = new Instances("fraud", list, 0);
        columns.setClassIndex(list.size() - 1);
    }

    static Instance wrap(double[] x, int label) {
        double[] values = Arrays.copyOf(x, x.length + 1);
        values[x.length] = label;
        Instance instance = new DenseInstance(1.0, values);
        instance.setDataset(columns);
        return instance;
    }

    // score entre 0 et 1 : part des votes qui disent « fraude »
    static double score(Classifier model, double[] x) {
        double[] votes = model.getVotesForInstance(wrap(x, 0));
        double total = 0;
        for (double v : votes) total += v;
        if (votes.length < 2 || total == 0) return 0;
        return votes[1] / total;
    }

    static void show(String[] names, long[][] counts, long n) {
        for (int i = 0; i < names.length; i++) {
            double detected = counts[i][0], falseAlarms = counts[i][1], missed = counts[i][2];
            double precision = detected + falseAlarms == 0 ? 0 : detected / (detected + falseAlarms);
            double recall = detected + missed == 0 ? 0 : detected / (detected + missed);
            System.out.println(String.format(Locale.ROOT,
                    "[MOA:%s] n=%d detectees=%d fausses_alertes=%d manquees=%d precision=%.2f rappel=%.2f",
                    names[i], n, (long) detected, (long) falseAlarms, (long) missed, precision, recall));
        }
        System.out.flush();
    }

    public static void main(String[] args) throws Exception {
        double threshold = args.length > 0 ? Double.parseDouble(args[0]) : 0.5;

        describeColumns();
        String[] names = {"HoeffdingTree", "AdaptiveRandomForest"};
        Classifier[] models = {new HoeffdingTree(), new AdaptiveRandomForest()};
        for (Classifier model : models) {
            model.setModelContext(new InstancesHeader(columns));
            model.prepareForUse();
        }

        long[][] counts = new long[models.length][3];   // détectées, fausses alertes, manquées
        long n = 0;
        System.out.println("[MOA] démarré, seuil=" + threshold);

        BufferedReader input = new BufferedReader(new InputStreamReader(System.in));
        String line;
        while ((line = input.readLine()) != null) {
            if (!line.contains("card_id")) continue;

            String card = field(line, "card_id");
            String city = field(line, "city");
            double amount = Double.parseDouble(field(line, "amount"));
            int truth = Integer.parseInt(field(line, "is_fraud"));
            long time = LocalDateTime.parse(field(line, "ts")).toInstant(ZoneOffset.UTC).toEpochMilli();

            double[] x = features(card, time, city, amount);

            for (int i = 0; i < models.length; i++) {
                boolean alert = score(models[i], x) > threshold;   // 1. il devine sans connaître la réponse
                if (truth == 1 && alert) counts[i][0]++;           // 2. avait-il raison ?
                if (truth == 0 && alert) counts[i][1]++;
                if (truth == 1 && !alert) counts[i][2]++;
                models[i].trainOnInstance(wrap(x, truth));         // 3. il apprend la vraie réponse
            }

            n++;
            if (n % 10000 == 0) show(names, counts, n);
        }

        System.out.println("[MOA] flux terminé");
        show(names, counts, n);
    }
}

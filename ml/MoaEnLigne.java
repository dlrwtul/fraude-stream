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
// Pour chaque transaction : calcul des features, test du modèle, bilan, puis apprentissage.
public class MoaEnLigne {

    static class Paiement {
        long temps;
        String ville;
        double montant;

        Paiement(long temps, String ville, double montant) {
            this.temps = temps;
            this.ville = ville;
            this.montant = montant;
        }
    }

    static final String[] NOMS = {"amount", "heure", "nb_60s", "nb_villes_5min", "ecart_s", "petit_precedent"};
    static Map<String, List<Paiement>> historique = new HashMap<>();
    static Instances colonnes;

    // lit un champ dans une ligne JSON
    static String champ(String ligne, String nom) {
        Matcher m = Pattern.compile("\"" + nom + "\"\\s*:\\s*\"?([^\",}]*)").matcher(ligne);
        return m.find() ? m.group(1) : "";
    }

    // mêmes 6 chiffres que ml/features.py
    static double[] features(String carte, long temps, String ville, double montant) {
        List<Paiement> recents = new ArrayList<>();
        for (Paiement p : historique.getOrDefault(carte, new ArrayList<>())) {
            if (temps - p.temps <= 300_000) recents.add(p);
        }

        int nb60s = 1;
        int petitPrecedent = 0;
        Set<String> villes = new HashSet<>();
        villes.add(ville);
        for (Paiement p : recents) {
            long ecart = temps - p.temps;
            if (ecart <= 60_000) nb60s++;
            if (ecart <= 120_000 && p.montant < 500) petitPrecedent = 1;
            villes.add(p.ville);
        }

        double ecartSecondes = 300;
        if (!recents.isEmpty()) {
            ecartSecondes = (temps - recents.get(recents.size() - 1).temps) / 1000.0;
        }
        int heure = (int) ((temps / 3_600_000L) % 24);

        recents.add(new Paiement(temps, ville, montant));
        historique.put(carte, recents);

        return new double[]{montant, heure, nb60s, villes.size(), ecartSecondes, petitPrecedent};
    }

    // 6 colonnes numériques + la classe (0 = normale, 1 = fraude)
    static void decrireColonnes() {
        List<Attribute> liste = new ArrayList<>();
        for (String nom : NOMS) liste.add(new Attribute(nom));
        liste.add(new Attribute("class", Arrays.asList("0", "1")));
        colonnes = new Instances("fraude", liste, 0);
        colonnes.setClassIndex(liste.size() - 1);
    }

    static Instance emballer(double[] x, int classe) {
        double[] valeurs = Arrays.copyOf(x, x.length + 1);
        valeurs[x.length] = classe;
        Instance instance = new DenseInstance(1.0, valeurs);
        instance.setDataset(colonnes);
        return instance;
    }

    // score entre 0 et 1 : part des votes qui disent « fraude »
    static double score(Classifier modele, double[] x) {
        double[] votes = modele.getVotesForInstance(emballer(x, 0));
        double total = 0;
        for (double v : votes) total += v;
        if (votes.length < 2 || total == 0) return 0;
        return votes[1] / total;
    }

    static void afficher(String[] noms, long[][] bilan, long n) {
        for (int i = 0; i < noms.length; i++) {
            double d = bilan[i][0], f = bilan[i][1], m = bilan[i][2];
            double precision = d + f == 0 ? 0 : d / (d + f);
            double rappel = d + m == 0 ? 0 : d / (d + m);
            System.out.println(String.format(Locale.ROOT,
                    "[MOA:%s] n=%d detectees=%d fausses_alertes=%d manquees=%d precision=%.2f rappel=%.2f",
                    noms[i], n, (long) d, (long) f, (long) m, precision, rappel));
        }
        System.out.flush();
    }

    public static void main(String[] args) throws Exception {
        double seuil = args.length > 0 ? Double.parseDouble(args[0]) : 0.5;

        decrireColonnes();
        String[] noms = {"HoeffdingTree", "AdaptiveRandomForest"};
        Classifier[] modeles = {new HoeffdingTree(), new AdaptiveRandomForest()};
        for (Classifier modele : modeles) {
            modele.setModelContext(new InstancesHeader(colonnes));
            modele.prepareForUse();
        }

        long[][] bilan = new long[modeles.length][3];   // détectées, fausses alertes, manquées
        long n = 0;
        System.out.println("[MOA] démarré, seuil=" + seuil);

        BufferedReader entree = new BufferedReader(new InputStreamReader(System.in));
        String ligne;
        while ((ligne = entree.readLine()) != null) {
            if (!ligne.contains("card_id")) continue;

            String carte = champ(ligne, "card_id");
            String ville = champ(ligne, "city");
            double montant = Double.parseDouble(champ(ligne, "amount"));
            int vraie = Integer.parseInt(champ(ligne, "is_fraud"));
            long temps = LocalDateTime.parse(champ(ligne, "ts")).toInstant(ZoneOffset.UTC).toEpochMilli();

            double[] x = features(carte, temps, ville, montant);

            for (int i = 0; i < modeles.length; i++) {
                boolean alerte = score(modeles[i], x) > seuil;
                if (vraie == 1 && alerte) bilan[i][0]++;
                if (vraie == 0 && alerte) bilan[i][1]++;
                if (vraie == 1 && !alerte) bilan[i][2]++;
                modeles[i].trainOnInstance(emballer(x, vraie));
            }

            n++;
            if (n % 10000 == 0) afficher(noms, bilan, n);
        }

        System.out.println("[MOA] flux terminé");
        afficher(noms, bilan, n);
    }
}

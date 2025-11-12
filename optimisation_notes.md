# 🧠 Rapport d’optimisation Spark

## 🎯 Objectif
Améliorer les performances du pipeline Spark du Lab 2 à l’aide de :
- Repartition
- Cache / persist
- Broadcast join
- Checkpoint

---

## 🔍 Expériences menées

| Paramètre | Temps d’exécution (sec) | Observations |
|------------|------------------------|---------------|
| 2 partitions | ... | Sous-parallélisation |
| 4 partitions | ... | Équilibre correct |
| 8 partitions | ... | Légère surcharge CPU mais plus fluide |

---

## 📈 Résultats

- **Cache** : accélère le recalcul après transformations répétées.  
- **Broadcast join** : évite les gros shuffles (très efficace pour petits DataFrames).  
- **Checkpoint** : ajoute de la tolérance aux pannes, utile pour workflows longs.

---

## 🧩 Spark UI

- Stage 1 : Lecture et repartition
- Stage 2 : Jointure broadcast
- Stage 3 : Checkpoint

🖼️ *Captures incluses ci-dessous* :
1. Plan d’exécution initial  
2. Repartition (8 partitions)  
3. Jointure optimisée  

---

## ✅ Conclusion
L’optimisation Spark réduit la durée totale d’exécution d’environ XX %.  
Le plan d’exécution est plus stable et plus facilement tolérant aux pannes grâce au checkpoint.

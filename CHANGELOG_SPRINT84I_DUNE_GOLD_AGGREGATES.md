# Sprint 84I — Dune Gold Aggregate Features

## Objectif
Créer une couche Gold Dune compacte à partir de la Silver Dune wide, afin de conserver le détail en Silver tout en produisant des signaux agrégés exploitables pour le ML et les régimes de marché.

## Ajouts
- Nouvelle commande CLI `dune-gold-aggregate`.
- Nouveau module `meta_data_factory.gold.dune_macro_gold`.
- Agrégats par métrique : somme, somme absolue, positif/négatif, moyenne, médiane, min/max, max abs, std, coverage, non-null count, HHI de concentration.
- Composites de domaine : bridge flow net/abs/concentration, stablecoin liquidity mean/sum/coverage, DeFi stress mean/max.
- Manifest Gold avec diagnostics, colonnes sources, politique PIT héritée de la Silver Dune.
- Tests Sprint84I.

## Philosophie
- Silver = feature lake détaillé par entité.
- Gold = signaux condensés, robustes, utilisables par ML/régime.

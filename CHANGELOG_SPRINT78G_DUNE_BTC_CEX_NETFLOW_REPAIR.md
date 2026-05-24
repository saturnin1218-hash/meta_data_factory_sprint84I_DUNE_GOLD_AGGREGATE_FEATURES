# Sprint 78G — Dune BTC CEX Netflow Repair

## Cause racine identifiée

`config/dune/sql/btc_cex_netflow.sql` était un placeholder :

```sql
WHERE false
```

Donc `btc_cex_netflow` ne pouvait techniquement jamais retourner de lignes.

## Correctif

- Remplacement du placeholder par une vraie requête DuneSQL.
- Utilisation de `cex.addresses` filtré sur `blockchain = bitcoin`.
- Calcul des inflows via `bitcoin.outputs` vers adresses CEX.
- Calcul des outflows via `bitcoin.inputs` depuis adresses CEX.
- Netflow = inflow - outflow.
- Patch identique dans `dune_corepack_v1.sql`.
- Ajout d’une requête diagnostic :
  - `config/dune/sql/diagnostics/btc_cex_netflow_diagnostics.sql`

## Résultat attendu

`btc_cex_netflow` ne doit plus être mécaniquement vide. Si le résultat reste vide, le diagnostic distinguera :

- absence de labels BTC CEX ;
- labels présents mais aucun flow sur la fenêtre ;
- données disponibles.

# Nexo Stream: dal fan-out V2 alla discovery lazy (modello D)
> **Stato attuale (30 dicembre)** — leggere il §13: log a blocchi e stato dei gruppi in memoria. I paragrafi 1–12 raccontano come ci si è arrivati e descrivono codice e tabelle che **non esistono più**.


> Punto di ripartenza: questo documento è committato **insieme** al codice che descrive. La base V2 è il commit `8638f32`; l'implementazione del modello D vive nello stesso commit di questo file. Lo schema del database è unico e non versionato: database incompatibili vengono rifiutati dalla validazione. Per recuperare l'SHA esatto: `git log -1 --diff-filter=A --format=%H -- STREAM_REFACTOR.md`. Nessuna affermazione qui implica una release pubblicata.
>
> **Aggiornamento 27 dicembre 2026**: un secondo intervento corregge una regressione del modello D con i limiti di default degli SDK e aggiunge pagine in profondità e commit condivisi tra fetch. Leggi §8 per primo: contiene i numeri da usare. Le tabelle del §5 restano come storico.

## In due minuti

Nexo è un singolo binario con quattro broker (store, pub-sub, queue, stream); solo **Stream** è stato modificato. Obiettivo: throughput del ciclo completo publish → fetch → ACK sul broker reale, accettando latenze ragionevoli in cambio. Principio guida:

> «Persisti gli eventi una volta, scopri il lavoro su richiesta, conserva soltanto ciò che resta da completare.»

```
PRIMA (V2, eager)                    DOPO (modello D, lazy)
publish ──► chiavi del batch         publish ──► append evento + posizione
            × gruppi dello stream                della chiave: stop
join/seek ──► InitEpoch paginata     join/seek ──► solo posizione di partenza
            prepara le lane                      (nessuna lane creata)
fetch ──► selezione lane pronte      fetch ──► discovery: scansione in passate,
            (economica)                        crea solo teste READY, poi
lane EMPTY persistenti               selezione + lease come prima
                                     lane temporanee, rimosse quando coperte
```

Esito in sintesi: nessun fan-out di publish per gruppi dormienti, la selezione è diventata più costosa, il drain di un log pre-riempito è più lento (il risparmio sul publish non c'è perché gli eventi esistono già). Numeri in §5.

Una **lane** è lo stato di consegna di una chiave per un gruppo (cursore, testa corrente, stato, tentativi). Una **epoch** è una generazione dello stato del gruppo, condivisa dai membri. Il primo join crea il gruppo se manca; gli altri membri entrano nella stessa epoch. Il seek ne crea una nuova e invalida i riferimenti alla precedente.

## 1. Contratto da preservare

Vincoli infrastrutturali, invariati:

- Un solo database SQLite `streams.sqlite3`, WAL, `synchronous = NORMAL`, checkpoint automatico a 4000 pagine. I commit confermati sopravvivono al crash del processo; con crash del sistema operativo o blackout si possono perdere i commit non ancora sincronizzati su disco.
- Un solo writer condiviso da tutti gli stream; coda bounded (default 16.384 comandi / 256 MiB). Il drain normale accorpa fino a 256 comandi, di cui al massimo 16 fetch; publish e update accorpati fino a 4096 elementi, salvo richiesta singola oversized. Seek, leave e disconnect chiudono il drain.
- Risposte e wake **dopo** il commit; errore di dominio via savepoint, errore fatale = rollback dell'intera transazione.
- Niente sharding, servizi esterni, partizioni utente, saghe. Nessuna modifica a SDK o formato wire.

Perché niente coda unbounded: sposterebbe il sovraccarico dal throughput alla memoria e al ritardo delle lease, degradando il sistema sotto carico invece di assorbirlo.

Contratto semantico, invariato:

- At-least-once: le riconsegne sono possibili e gli effetti esterni del consumatore devono essere idempotenti. Se il produttore ritenta un publish dopo una risposta persa può creare duplicati.
- Per (stream, gruppo, chiave) esiste **una sola lease valida alla volta**, con receipt fresco e fencing per epoch: un receipt stantio o di una epoch superata viene rifiutato.
- Gruppi distinti sono indipendenti; più membri per gruppo; eventi senza chiave consegnati come singleton; ticket equi tra lane pronte; pull con long-poll; ACK cumulativo.
- Crediti in eventi e byte logici (non batch né frame codificato); budget di messaggi e di risposta.
- Esempio: nello stesso gruppo il consumatore C1 riceve il batch A1,A2,A3 e C2 riceve B1 (un secondo gruppo procederebbe in modo indipendente). Un checkpoint parziale con `completed=2` conferma A1,A2 e lascia A3 in lease: per quel batch resta 1 solo evento pendente. **Retry** (fallimento noto) ripropone dopo `ack_wait` o parcheggia se i tentativi sono esauriti; **Release** rende subito disponibile il suffisso senza consumare un tentativo. Disconnessione, scadenza della lease e restart recuperano il lavoro entro il limite di tentativi.
- DLS (dead-letter stream): il lavoro che supera `max_deliveries` viene parcheggiato con tutta la coda della chiave (park-all) ed è ispezionabile e rigiocabile tramite replay intents.
- Il seek con fencing **azzera lo stato del gruppo**; l'ACK **non cancella** l'evento — lo rimuove solo la retention.
- `ack_floor` è la frontiera originale risolta, non la prova del callback.

## 2. Prima: dove pagava la V2

Eventi immutabili con `seq` di stream e `stream_keys` numerico. La lane era **per gruppo × chiave**, non per evento; il keyless era già lazy. Però:

- ogni publish eseguiva il fan-out verso ogni gruppo sulle chiavi del batch, anche senza nessun iscritto;
- join/seek avviava `InitEpoch` paginata che scorreva il dizionario delle chiavi e preparava una lane per ciascuna con lavoro pendente, senza copiare gli eventi;
- le lane EMPTY sopravvivevano anche dopo l'ACK, fino alla pulizia legata alla retention: 131.072 righe dopo un trial a 65.536 chiavi.

Due costi indipendenti: il fan-out applicativo e il costo fisso del B-tree eventi + WAL. Perché non un canale unbounded o più writer: nel prototipo storico di riuso il picco campionato era 25/16384 — un picco, non carico continuo — e Stream non è Queue; più writer separati sono stati misurati e scartati (§3).

## 3. Esperimenti che hanno guidato la scelta

Attenzione: questi prototipi **non sono baseline confrontabili** e le loro fonti sono opzionali, non la baseline committata. Erano pagine semplificate (una pagina per gruppo, ACK completo) senza lease concorrenti, parziali, DLS, retry, seek o retention; gli archivi locali stanno in `scratch/stream-lab/archive/` (ignorata da git, può mancare) e non sono referenziabili. Nessuna previsione di throughput reale.

Prototipi manager Rust (`wor` = B-tree eventi, `hybrid` = righe + FTS5 per intervallo, `fts` = packed + FTS5, `scan` = righe senza indice):

| prototipo | Publish a 64 chiavi (eventi/s) | Misto lungo (eventi/s) | Frame WAL (sonda separata, 20.000 eventi) |
| --- | ---: | ---: | ---: |
| wor | 167.904 | 142.367 | 15.178 |
| hybrid | 382.591 | 280.802 | 6.509 |
| fts | 606.567 | 406.881 | 4.524 |
| scan | 510.041 | 310.044 | 4.982 |

- Ricerca del prossimo evento di una chiave dopo 29.999 eventi di altre chiavi: 3,12 / 47,92 / 32,33 µs per wor/hybrid/fts. I prototipi FTS accettavano chiavi di al massimo 16.000 **byte per chiave** anziché i 65.535 byte del protocollo.
- Finestre: w4 con 1.600 marker per 100k eventi su 64 chiavi ricorrenti, 60.000 per 60.000 eventi sparsi.
- Bulk SQL puro: righe 195.110 → 5.046 chiamate, ma frame WAL 31.042 → 31.041.
- Reuse lab (64 chiavi, 16 gruppi): 143.406 → 199.815 con cache → 212.335 con cache + ACK ordinati; problemi di consistenza irrisolti.
- WAL A/B/C: 416.600 / 422.249 / 501.842 eventi/s (1,28M eventi; checkpoint automatico rusqlite 0.40.2 vs 0.44 vs checkpoint separato) — tenuto l'automatico.
- Quattro writer/DB separati, prototipo hybrid 64 stream: 129.298 → 290.146, ma un solo stream 282.532 → 283.279 — escluso.
- Storico TCP Docker (ambiente e semantica diversi): base 320k; 64 chiavi 2 gruppi: v2 57.213, hybrid 260.204, fts 407.528, NATS 145.079, Queen 143.223, Rabbit 467.666 (Single Active Consumer).
- Storia lunga senza retention, 10.485.760 eventi per prototipo, prima vs ultima tranche da 1.048.576: hybrid 282.585 → 236.084, fts 397.240 → 381.417 — una run, non monotono, non V3.
- Simulazioni Python: prev_seq + albero del minimo solo simulati, costo di mantenimento ignoto; skip summaries rinviate perché insiemi esatti di chiavi bloccate con cap possono degenerare in scansione.

Scelte: indice ordinario per manutenibilità e per il caso della chiave rara. Linked list scartate; cache/FTS/blob/skip-index **rinviati**, non esclusi in modo categorico. Preferenza dell'utente: semplicità relazionale e una riga per chiave attiva.

## 4. Oggi: cosa fa il modello D

**Invariante principale**: l'assenza di una lane significa «risolto» solo fino a `scanned_seq`. Oltre quel punto può ancora esserci lavoro nel log. Mai avanzare oltre un evento senza poter dimostrare che è risolto o che sarà recuperabile.

Rappresentazione: `seq` di stream e `key_pos` per chiave, entrambi u64 big endian. Indici: `events_key_pos(stream_id, key_id, key_pos)` per chiave e il covering parziale `events_keyed_scan(stream_id, seq, key_id, key_pos) WHERE key_id<>0` — il keyless è escluso solo dal secondo e ha una tabella propria, `keyless_deliveries`. Posizioni: `start_after_seq` (origine dell'epoch) vs `scanned_seq` (watermark della discovery) vs `cursor_pos` (ultimo originale risolto, non necessariamente confermato via ACK); `keyless_cursor_pos` separato. **`scanned_seq` non è `ack_floor`.** Stati per chiave: 0 Empty/fence, 1 Ready, 2 Leased, 3 Parked, 4 Waiting.

Formula di `ack_floor`: `min(prima seq originale irrisolta per lane, prima keyed non esaminata e non risolta, prima keyless originale pendente, prima keyless nuova) - 1`, escludendo parked e replay; i candidati mancanti sono ignorati, se nessuno vale `last_seq`; il floor non scende mai sotto `max(start_after_seq, retained_after_seq)`.

Algoritmo di discovery (in fetch, prima della selezione):

- Controlla i crediti e la quota ready (`max_key_batches` ecc.); scansione bounded a 1024 righe più una di lookahead; finestra iniziale piccola (64) a domanda ridotta, estesa quando il prefisso è bloccato. Nonostante il WAL, la discovery blocca comunque il writer: gira sulla **stessa connessione**.
- Fairness: una lane extra solo se `ready == cap`; se `ready > cap` nessuna lane nuova. Mai saltare lavoro non rappresentato.
- Una selezione non vuota torna **immediatamente**; solo una pagina vuota con progresso e altro lavoro innesca il re-submit interno via `PendingReply` — non l'esaurimento dei crediti. Bound allo snapshot iniziale per wait=0, deadline per il long-poll; il ricevitore si iscrive ai watch prima del submit e il publish sveglia a livello di stream.
- Span-skip: dopo 32 righe consecutive della stessa chiave e ≥256 seq in avanti, si salta alla coda della chiave solo se Δseq = Δpos (contiguità provata); chiavi interleaved falliscono la prova e restano lineari.
- Esempio: A1 B1 A2, conferma di A1+A2 prima di B1 — una fence temporanea `state=0` evita il duplicato. Un batch può estendersi a tutto il backlog della chiave, senza limite di distanza dalla scansione (§8). Le teste non risolte restano; l'unpark può saltare in coda.
- Perché restavano righe dopo il consumo: `recompute_lane` reinseriva lavoro ben oltre la scansione tramite `next_event_pos`. Correzione: teste ricalcolate filtrate a `seq <= scanned_seq`. La scansione elimina la fence quando raggiunge il cursore; anche la retention la elimina se gli eventi coperti sono scaduti.
- DLS: range aperti, incluso il replay fallito di nuovo (corretto il silent skip degli originali successivi).
- Retention paginata: fino a 16 stream per passata, 1024 eventi di prefisso scaduto per stream; recovery di avvio a 1024 lease per scansione in una singola transazione (non tutto lo startup); GC orfani.
- Pagina in profondità: ogni chiave scelta riserva spazio per il proprio backlog (almeno 8 eventi, se li ha) prima di ammettere la successiva; l'ordine resta quello dei ticket, quindi le chiavi escluse aprono la pagina seguente.
- Oggi **nessun reader pool**.

## 5. Risultati sul broker completo

Fonte congelata: [tests/stress_tests/stream-lazy.md](tests/stress_tests/stream-lazy.md) — build release locali, macOS arm64, V2 `8638f32` vs modello D; mediane di tre trial TCP con alternanza, DB fresco per trial, loopback, 8 publisher, batch da 100, eventi JSON da 512 byte; fetch 512 messaggi/512 chiavi/512 per chiave/10 MiB; uno stream, 64 chiavi round-robin, due gruppi attivi, un membro per gruppo salvo diversa nota. Ogni evento sorgente conta una volta, non una per gruppo; il timing live include l'ultimo ACK confermato. Il client verifica in diretta ID, chiave, payload, duplicati, esiti degli ACK e ordine di producer/chiave **per worker**, non tra worker. Sono confronti di workload, non stime di capacità.

| Carico | Eventi | V2 eventi/s | Lazy eventi/s | Variazione |
| --- | ---: | ---: | ---: | ---: |
| Solo publish, nessun gruppo | 64.000 | 172.364 | 239.347 | +38,9% |
| Solo publish, 1.000 gruppi dormienti | 64.000 | 8.573 | 224.547 | +2.519% |
| In diretta, 1 chiave | 128.000 | 213.179 | 212.685 | -0,2% |
| In diretta, 64 chiavi | 128.000 | 70.707 | 79.309 | +12,2% |
| In diretta, 65.536 chiavi | 128.000 | 20.976 | 27.001 | +28,7% |
| In diretta, 70% su 16 chiavi, 30% su 4.096 | 320.000 | 30.284 | 38.189 | +26,1% |
| In diretta, 1 gruppo | 64.000 | 112.818 | 126.372 | +12,0% |
| In diretta, 16 gruppi | 64.000 | 13.875 | 14.246 | +2,7% |
| In diretta, 1 gruppo con 4 membri | 64.000 | 102.363 | 108.579 | +6,1% |
| In diretta, 64 stream | 128.000 | 19.947 | 21.416 | +7,4% |
| In diretta, lunga durata | 1.280.000 | 62.056 | 72.788 | +17,3% |
| Drain di log pre-riempito, join incluso | 320.000 | 134.280 | 127.026 | -5,4% |

Nota latenza: publish batch p99 con 1.000 gruppi dormienti 733,86 → 12,31 ms. Tutti i 36 trial lazy terminavano con zero `key_lanes` **dopo il consumo** (nei trial di solo publish la verifica avveniva fuori dal tempo misurato); eventi trattenuti e dizionario delle chiavi restano fino alla retention.

Lavoro del writer sulla fase mista (ms accumulati sul writer, non latenze per messaggio; un trial strumentato per build; frame WAL = delta per commit, non dimensione del file). La selezione include validazione del membro, discovery, scritture di stato ready e pianificazione del batch; il commit include il checkpoint automatico.

| Lavoro writer | V2 | Lazy |
| --- | ---: | ---: |
| Publish (ms) | 2.029 | 806 |
| Selezione (ms) | 889 | 2.831 |
| Caricamento payload e chiavi (ms) | 602 | 617 |
| Assegnazione (ms) | 909 | 780 |
| Aggiornamenti (ms) | 1.366 | 1.219 |
| Commit (ms) | 4.303 | 2.178 |
| Frame WAL | 646.339 | 324.874 |

Il misto guadagna da publish più economico e meno scritture WAL; la discovery è ora più costosa. Un drain pre-riempito esclude il risparmio di publish e ogni gruppo attivo lavora in modo indipendente. Eventi sorgente vs delivery completate sono grandezze diverse: non confrontare con i prototipi di §3.

Casi limite:

- **Prefisso bloccato**: un membro trattiene A1; dopo 1.000.000 altri eventi A e B1, un secondo membro esegue un fetch senza attesa. Mediana primo fetch di B: V2 0,246 ms — lazy iniziale 249 ms — lazy con span-skip 0,458 ms; fetch successivo 0,248 ms; confermando A1 si riparte da A2 (tre trial, payload da un byte).
- **Manutenzione** (mediana di tre trial locali recipe; 4.096 chiavi, payload 128 byte, 16 gruppi dormienti, un gruppo con 32 lease aperte): dopo riapertura recovery lease 0,551 vs 0,448 ms con 69.632 vs 32 lane trattenute; scadenza di tutti gli eventi + pruning chiavi 627 vs 62 ms; transazione più lunga per trial 123 vs 2,94 ms. Migrazione di avvio esclusa.
- **Slot chiave ristretti** (superato dal §8; `bench_stream_drain_keyed_batches` in-process, singole run non TCP; 24.000 eventi, 64 chiavi, 16 slot, 32 eventi per chiave): 612.091 → 308.631 → 508.246 eventi/s e 48 → 70 → 48 fetch, dove il secondo valore è una passata di lookahead e il terzo due quando gli slot chiave limitano. I trial TCP usavano limiti uguali per messaggi e chiavi, quindi non sono influenzati.
- Leak iniziale: 41.160 fence temporanee `state=0` residue a 65.536 chiavi, corretto a **0**; la V2 ne tratteneva 131.072 per costruzione.

Singole run dai file di stress (non mediane storiche; la pipeline Rust viene dall'output di stress, non dal docstring):

- TS: publish concorrente 155.614 → 160.962; batch 496.821 → 771.168; subscribe+ACK 110.471 → 99.511; publish sequenziale 14.383 → 15.567.
- Python: publish concorrente 48.410 → 49.854; batch 394.382 → 405.090; subscribe+ACK 66.169 → 66.109; sequenziale 7.796 → 8.192.
- Rust: publish concorrente x16 142.215 → 162.385; batch 100 con 20.000 chiavi e 4 gruppi 24.089 → 187.898; pipeline 64 chiavi: g1 17.443 → 20.838, g4 6.319 → 7.140 eventi/s sorgente.

## 6. Verifiche e riproduzione

Stato delle verifiche all'atto del commit:

- (Conteggi del primo commit; quelli attuali sono nel §8.) Rust: 50 unit test Stream, 75 integration test — verdi.
- Python: 79 test Stream (e2e + unit) — verdi; TS Stream — verdi.
- Codegen sync, parità matrix, clippy `--all-targets` (warning preesistenti non correlati), suite Rust complete, type check TS/Python, build SDK — verdi.
- **Il gate globale `scripts/check.sh` NON è verde**: 5 failure TS Pub/Sub; nella run Python completa manuale 3 failure Pub/Sub e teardown rimasto appeso. Nessuna prova che siano preesistenti su baseline pulita, ma nessuna modifica al codice Pub/Sub in questo commit. Da chiarire prima di qualsiasi release — nessuna affermazione di release è fatta qui.

Test chiave per nome: scenari di parità `stream_blocked_prefix_refill` e `rust_stream_blocked_prefix_restart`; regressioni interne `confirmation_ahead_of_scan_keeps_sparse_fence_without_duplicates` e `incompatible_schema_fails_closed`.

Processo: matrix-first in [test-matrix.md](test-matrix.md), regole in [AGENTS.md](AGENTS.md). Comandi mirati:

```bash
cargo test --lib brokers::stream:: && cargo test --test stream_tests
cargo test --release --test stress_tests stream::bench_stream_ -- --test-threads=1 --nocapture
node scripts/gen-wire.mjs --check && node scripts/check-test-parity.mjs
(cd sdk/ts && npm test -- tests/e2e/stream tests/unit/stream)
(cd sdk/ts && npm test -- tests/stress/test-stress.test.ts -t 'STREAM -' --disableConsoleIntercept --reporter=verbose)
(cd sdk/py && .venv/bin/pytest -q --timeout=45 tests/e2e/stream tests/unit/stream)
(cd sdk/py && .venv/bin/pytest -s tests/stress/test_stress.py -k stream)
PATH="$PWD/sdk/py/.venv/bin:$PATH" bash scripts/check.sh
```

Le suite SDK vanno eseguite **in sequenza** con la porta 7654 libera (la global-setup fallisce se è occupata).

Artefatti locali opzionali in `scratch/stream-lab/archive/model-d/`: i log `model-d-paired-final.jsonl`, `model-d-profile-{before,final}.jsonl`, `model-d-blocked-final.jsonl`, `model-d-gate.log` e gli script `model_d_tcp.py`, `model_d_blocked.py`, `model_d_profile.py`, `model_d_maintenance.py` dipendono da staging e nomi locali, **non sono versionati**, possono mancare e non costituiscono una riproduzione a comando singolo: un clone pulito richiede un harness TCP equivalente.

Schema unico e non versionato: un database nuovo viene creato dallo schema corrente; uno esistente viene validato e, se manca di oggetti o colonne richiesti, l'apertura fallisce senza modificarlo. In pre-produzione i database locali incompatibili vanno rimossi e ricreati.

## 7. Problemi aperti

Da affrontare solo se un caso d'uso reale li rende visibili:

1. Prefisso bloccato interleaved (A, C, …, B) oltre 1M eventi con insiemi bloccati variabili; costo di `ack_floor` su join potenzialmente lineare.
2. Storia più grande della RAM, retention con gruppi lenti.
3. Recupero arretrati con `concurrency` 16: 10-13% sotto la V2 con 1-3 gruppi. La discovery avviene durante la lettura, la V2 preparava le lane prima.
4. Ciclo di vita della lane (INSERT, lease, ricalcolo, DELETE su 8 indici secondari): è il costo principale rimasto con chiavi da un solo evento. Claim diretto in LEASED e meno indici sono opzioni a contratto invariato; le lease in memoria sono rinviate per complessità.

Rinviato: valutare un reader pool WAL per discovery/lettura payload pura, con rivalidazione atomica sul writer (seek, lease, crediti, retention, candidati stantii) e attenzione ai rischi snapshot/checkpoint di SQLite. Rimandare cache/FTS/blob.

Per riprendere in una nuova chat: «Leggi `AGENTS.md` e `STREAM_REFACTOR.md`. Parti dal §8. Conserva le garanzie del §1 e misura ogni proposta con i limiti di default degli SDK, contro la V2 e contro lo stato attuale.»

## 8. Secondo intervento: limiti reali degli SDK

**Perché.** Tutti i benchmark precedenti chiedevano 512 slot chiave per fetch. Gli SDK usano `concurrency=16`, `batchSize=100`, `keyBatchSize=32`. Con quei limiti e chiavi tipo `orderId` il modello D era più lento della V2: 1,3 eventi per lease contro 3,6-5, perché il batch si fermava a 1024-2048 eventi oltre la scansione.

**Cosa cambia** (nessuna modifica a wire o SDK; schema unico e non versionato):

1. Il batch cresce su tutto il backlog della chiave.
2. Pagine in profondità (`MIN_KEY_DEPTH = 8`): meno chiavi per pagina, ciascuna con il suo backlog. Alzare la `concurrency` non rallenta più il recupero arretrati.
3. Fino a 16 fetch condividono un commit (`MAX_BATCH_FETCHES`). Le risposte partono comunque dopo il commit; il tetto limita payload in memoria e latenza della prima fetch.

**Risultati.** Eventi sorgente al secondo, mediane di 3 trial TCP, MacBook Pro M4 Pro, build release, DB fresco per trial. Ordini: 6 eventi per chiave, 5.000 ordini aperti insieme, payload 512 byte, limiti di default degli SDK. "D" è il primo commit.

| Carico | V2 | D | Attuale | vs V2 |
| --- | ---: | ---: | ---: | ---: |
| Ordini, 1 gruppo | 24.833 | 18.873 | 29.166 | +17% |
| Ordini, 3 gruppi | 13.880 | 9.077 | 16.191 | +17% |
| Ordini, 10 gruppi | 4.814 | 3.030 | 6.302 | +31% |
| Ordini, 20 gruppi | 1.973 | 1.578 | 2.912 | +48% |
| Ordini, 3 gruppi con 4 membri | 7.734 | 8.726 | 12.594 | +63% |
| Utenti (distribuzione Zipf), 3 gruppi | 9.555 | 10.241 | 12.092 | +27% |
| Senza chiave, 3 gruppi | 33.157 | 34.109 | 34.219 | +3% |
| Arretrati, 16 slot, 1 gruppo | 88.942 | 28.426 | 80.381 | -10% |
| Arretrati, 16 slot, 3 gruppi | 35.629 | 10.774 | 30.969 | -13% |
| Arretrati, 64 slot, 1 gruppo | 40.677 | 42.601 | 75.909 | +87% |
| Misto del §5 (512 slot) | 30.845 | 37.730 | 53.501 | +73% |
| Drain del §5 (512 slot) | 131.277 | 123.192 | 122.558 | -7% |

La riga a 1 gruppo viene da una serie separata, con gli stessi limiti.

- **Ritmo fisso**: a 5.000 eventi/s con 3 gruppi il p99 di consegna è 8,0 ms contro 13,4 della V2; a 2.000 con 10 gruppi 6,5 contro 12,4. A 5.000 con 10 gruppi nessuna versione tiene il passo (4.259 contro 4.018).
- **SDK TypeScript reale**, arretrati: con callback vuoto 47.653 contro 51.907 a 16 slot e 66.580 contro 37.774 a 64. Con callback da 5 ms domina l'applicazione: circa 2.750 e 11.000 eventi/s con tutte le versioni.
- **Costo noto dei commit condivisi**: -9% rispetto a D nel solo caso 1 gruppo, 64 chiavi, 512 slot. Con ordini e 1 gruppo l'effetto non compare. Chiudere il drain al primo publish dopo una fetch non recupera quel caso e dimezza circa il guadagno a 10 gruppi: scartato.
- **Fence temporanee**: se il consumatore si ferma subito dopo l'ultimo ACK possono restare righe `state=0` (62.468 a 65.536 chiavi e 2 gruppi). Le poll successive le eliminano senza riconsegne; al massimo una per chiave e gruppo.

**Verifiche.** Rust: 57 unit test Stream e 78 integration test; TS 77 e Python 79 test Stream; codegen, parità matrix e clippy verdi. Test nuovi: `rust_stream_sparse_backlog_batches_per_key`, `rust_stream_sparse_backlog_restart`, `rust_stream_pages_favor_key_backlog`; unit su retry e disconnect oltre la scansione, chiavi singole, keyless, rimozione delle fence, commit condivisi ed errori isolati. Pub/Sub escluso dal perimetro.

Harness locale: `scratch/stream-lab/real/` (`build.py`, `run.py`, `report.py`), non versionato.

## 9. Riduzione query e indici dopo §8

Dopo il secondo intervento la lane pagava ancora il ciclo di vita completo:
discovery `INSERT` READY, fetch `UPDATE` LEASED, ACK con tre `SELECT` di
ricalcolo e `DELETE`. Con i limiti SDK di default (100 messaggi, 32 per
chiave, 16 slot) e 5.000 chiavi, un evento per chiave costava 6,815 statement
SQL per evento (4,25 di ACK); con 6 eventi per chiave 1,469.

Modifiche applicate (schema unico, senza versionamento):

- rimossi `lane_head_expiry` (nessun uso) e `nonempty_lanes_by_key`
  (`lanes_by_key` copre le query di pruning);
- aggiunti a `key_lanes` `cursor_seq` (seq dell'ultimo originale risolto),
  `has_replay` e `lease_last_seq`;
- il fast path di ACK usa `stream_keys.last_pos` e `cursor_seq` per
  decidere senza query se cancellare la lane o lasciare una fence;
  `replay_intents` viene interrogato solo quando `has_replay <> 0`;
- discovery inserisce le teste fresche in batch e ritira le fence in batch.

Il claim diretto in `LEASED` è implementato: discovery restituisce le teste
fresche al fetch; il fetch carica metadati e coda in un solo scan CTE, inserisce
in batch le teste selezionate direttamente come `LEASED` e inserisce come
`READY` solo quelle non selezionate (cap/budget). Il join dei metadati usa un
`CROSS JOIN` esplicito su `events` per evitare che SQLite, con poche righe
fresche, scelga un piano che scansiona `stream_keys`.

Misure in-process Rust manager, 128 byte di payload, 1 gruppo, limiti SDK,
mediana di tre run in-process per la forma keyed; il controllo TCP è sotto:

| Forma | SQL/evento prima | SQL/evento dopo | Eventi/s prima | Eventi/s dopo |
| --- | ---: | ---: | ---: | ---: |
| 1 evento/chiave, 5.000 chiavi | 6,815 | **1,940** | 42,942 | **57,505** |
| 6 eventi/chiave, 5.000 chiavi | 1,469 | **0,657** | 168,577 | **196,993** |

Sul benchmark `bench_stream_drain_keyed_batches`:

| Caso | SQL/evento prima | SQL/evento dopo | Eventi/s prima | Eventi/s dopo |
| --- | ---: | ---: | ---: | ---: |
| 1 chiave, batch 1 | 15,006 | 14,006 | 6,581 | 7,031 |
| 1 chiave, batch 32 | 0,532 | 0,500 | 158,284 | 168,467 |
| 64 chiavi, batch 1 | 6,813 | 3,933 | 46,751 | 51,388 |
| 64 chiavi, batch 32 | 0,313 | 0,187 | 498,582 | 530,077 |

Verifica TCP con build release, client Go, stessi casi di `target/model-d-tcp` ma
su tre trial (mediana; confronto V2 `8638f32` vs schema attuale):

| Caso TCP | V2 eventi/s | Attuale eventi/s | Variazione | Lane dopo |
| --- | ---: | ---: | ---: | ---: |
| k64 (128.000 eventi, 64 chiavi) | 70.621 | 83.231 | +18% | 0 |
| mix (320.000 eventi, chiavi miste) | 30.867 | 57.798 | +87% | 0 |
| g16 (64.000 eventi, 16 gruppi) | 13.854 | 16.399 | +18% | 0 |

La verifica TCP precedente usa payload e limiti del vecchio harness (512 slot),
non i limiti SDK di default; serve come controllo di direzione, non come
sostituto del §8.

Confronto TCP reale con limiti SDK (`100 messaggi`, `32 per chiave`, `16 slot`),
tre trial alternati per modello, database fresco per trial, build precedente
(`scratch/stream-lab/real/bin/final`) contro lo schema attuale (`bin/schema`).
La macchina non era completamente idle (load medio 2,3–4,2): i valori sono
confronti relativi, non capacità assolute.

| Caso SDK | Precedente eventi/s | Attuale eventi/s | Variazione |
| --- | ---: | ---: | ---: |
| orders, 1 gruppo | 29.160 | 30.660 | +5,1% |
| orders, 3 gruppi | 16.510 | 17.923 | +8,6% |
| orders, 10 gruppi | 6.467 | 7.015 | +8,5% |
| orders, 20 gruppi | 3.002 | 3.446 | +14,8% |
| orders, 3 gruppi, 4 membri | 12.990 | 14.545 | +12,0% |
| users Zipf, 3 gruppi | 12.570 | 13.847 | +10,2% |
| keyless, 3 gruppi | 35.959 | 36.351 | +1,1% |
| catch-up 16 slot, 1 gruppo | 82.648 | 91.147 | +10,3% |
| catch-up 16 slot, 3 gruppi | 32.011 | 35.684 | +11,5% |
| catch-up 16 slot, 10 gruppi | 8.643 | 9.991 | +15,6% |
| catch-up users 16 slot | 105.692 | 110.023 | +4,1% |
| catch-up 64 slot | 78.024 | 81.267 | +4,2% |
| orders batch, 1 gruppo | 48.428 | 51.191 | +5,7% |
| orders batch, 3 gruppi | 24.637 | 26.532 | +7,7% |
| fixed 64 chiavi, 3 gruppi | 32.706 | 33.896 | +3,6% |

Test aggiunti per il claim diretto e il fail-closed: 58 unit test Stream e 78
integration test Rust; TS 77 e Python 79 test Stream verdi.

**Rimozione indici rari (applicata).** `lane_normal_frontier` (solo `ack_floor`
al join) e `lane_owners` (solo leave/disconnect) sono stati rimossi. Sui tre
trial TCP con limiti SDK il guadagno è +2–9% (orders 10 gruppi +6,0%, 20
gruppi +8,9%, catch-up +2–3%); in-process +6–9%. Il costo misurato delle
operazioni rare resta basso: `ack_floor` 0,29 ms a 5.000 lane e 4,23 ms a
65.536; rilascio membro con tutte le lease 1,04 ms e 13,01 ms.

Esperimento negativo: aggiornare tutte le lease keyed con un solo
`UPDATE ... FROM`/`RETURNING` riduce gli statement a 1,94/evento, ma la run
in-process a un evento/chiave è più lenta (~44k contro ~51,7k eventi/s):
tenuto l'aggiornamento per lane. Il claim diretto in `LEASED` è stato
implementato separatamente e misurato sopra.

## 10. Stato dopo gli esperimenti su schema e indici

Checkpoint corrente: `c90639d` (`perf(stream): drop rare-path lane indexes`),
dopo `4b3145b` (`perf(stream): streamline keyed lane lifecycle and indexes`) e
`6e5f059` (pagine in profondità + commit condivisi). Il ramo è pulito.

Vincoli correnti dell'utente: **niente reader pool, niente sharding, niente
cache applicativa**. Restano un solo database SQLite, un solo writer e un solo
stream; l'obiettivo è ottimizzare tabelle, query e indici del singolo stream
preservando lease, ACK, DLS, replay, retention, recovery e atomicità.

Risultati già misurati (dettagli nelle sezioni precedenti):

- schema compatto, fast ACK, claim diretto e discovery batch: da ~42,9k a
  ~57,5k eventi/s in-process sul caso 1 evento/chiave, SQL/evento da 6,815 a
  1,940; sul caso 6 eventi/chiave da ~168,6k a ~197,0k e SQL/evento da 1,469
  a 0,657;
- variante A (rimozione `lane_normal_frontier` e `lane_owners`): in-process
  ~62,7k/s (1 evento/chiave) e ~208,8k/s (6 eventi/chiave); TCP con limiti SDK
  +2,1–8,9% rispetto a `4b3145b`, costo operazioni rare accettabile;
- variante B (`WITHOUT ROWID` su `key_lanes`): scartata, ~177,6k/s sul caso
  backlog contro ~197k baseline;
- variante C (DELETE lane in batch per ACK): scartata, SQL da 9.699 a 5.012
  ma throughput ~61,9k/s contro ~62,7k/s.

Esperimenti conclusi in copie temporanee sotto `target/`, senza modificare il
ramo principale oltre a `c90639d`:

- `target/exp-d` (normalizzazione `owner`/`connection_id` in `member_no`):
  58+78 test verdi, ma ~60,9k/s (1 evento/chiave) e ~199,7k/s (6 eventi)
  contro ~62,7k/~208,8k della variante A; nessun guadagno, scartata;
- `target/exp-e` (split `key_states` + `key_leases`): 58+78 test verdi;
  in-process ~66,6k/~203,6k (+8,7%/+3% vs A), ma TCP con limiti SDK misto
  (-2,3% catch-up, -0,8% orders g3, +3,7% g10, +1,5% w4, +0,5% users,
  -0,4% g20); complessità molto maggiore e costo doppio su fence/backlog,
  non abbastanza per adottarla;
- `target/exp-f-*` (`WITHOUT ROWID` su `keyless_deliveries`, `events`,
  `stream_keys`): tutti i test verdi; keyless non tocca il percorso keyed,
  events ~-3–4% (indici più grandi), stream_keys solo +1–2% nel rumore;
  scartate;
- `target/exp-g` (ID interni interi `stream_no`/`epoch_no`): 58+78 test verdi,
  ma ~56,5k/s e ~187,1k/s, peggio della variante A; scartata;
- variante C (batch DELETE lane): SQL da 9.699 a 5.012, ma ~61,9k/s contro
  ~62,7k/s; scartata.

Decisione: tenere `c90639d` (variante A) e non applicare B/C/D/E/F/G. Il
margine ulteriore con soli indici/schema è modesto; il limite per 10–20
gruppi resta il writer unico e la moltiplicazione delle consegne per gruppo.

Per riprendere in una chat pulita: leggere `AGENTS.md` e questo documento
(§1 contratto, §8 secondo intervento, §9 schema/claim, §10 stato e vincoli).
Le copie `target/exp-*` sono temporanee e non versionate; i benchmark TCP con
limiti SDK usano `scratch/stream-lab/real/run.py` e `bin/client`, non versionati.

## Mappa del codice

| area | file |
| --- | --- |
| discovery lazy | [src/brokers/stream/domain/recipes/discovery.rs](src/brokers/stream/domain/recipes/discovery.rs) |
| fetch / horizon / scan_more | [src/brokers/stream/domain/recipes/fetch.rs](src/brokers/stream/domain/recipes/fetch.rs) |
| publish | [src/brokers/stream/domain/recipes/publish.rs](src/brokers/stream/domain/recipes/publish.rs) |
| membership / ack_floor | [src/brokers/stream/domain/recipes/membership.rs](src/brokers/stream/domain/recipes/membership.rs) |
| aggiornamenti batch/ACK | [src/brokers/stream/domain/recipes/updates.rs](src/brokers/stream/domain/recipes/updates.rs) |
| DLS / park / replay | [src/brokers/stream/domain/recipes/dls.rs](src/brokers/stream/domain/recipes/dls.rs) |
| lane, fence | [src/brokers/stream/domain/recipes/lanes.rs](src/brokers/stream/domain/recipes/lanes.rs) |
| retention paginata | [src/brokers/stream/domain/recipes/retention.rs](src/brokers/stream/domain/recipes/retention.rs) |
| schema, validazione, recovery | [src/brokers/stream/domain/storage.rs](src/brokers/stream/domain/storage.rs) |
| effetti scan_more | [src/brokers/stream/domain/ops.rs](src/brokers/stream/domain/ops.rs) |
| writer engine | [src/brokers/stream/durable/engine.rs](src/brokers/stream/durable/engine.rs) |
| catena di re-submit | [src/brokers/stream/worker.rs](src/brokers/stream/worker.rs), [src/brokers/stream/manager.rs](src/brokers/stream/manager.rs) |
| test unitari recipes | [src/brokers/stream/domain/recipes/tests/](src/brokers/stream/domain/recipes/tests/) |
| integration test Rust | [tests/stream_tests/ordering.rs](tests/stream_tests/ordering.rs) |
| stress manager | [tests/stress_tests/stream.rs](tests/stress_tests/stream.rs), [tests/stress_tests/main.rs](tests/stress_tests/main.rs) |
| misure TCP congelate | [tests/stress_tests/stream-lazy.md](tests/stress_tests/stream-lazy.md) |
| stress SDK | [sdk/ts/tests/stress/test-stress.test.ts](sdk/ts/tests/stress/test-stress.test.ts), [sdk/py/tests/stress/test_stress.py](sdk/py/tests/stress/test_stress.py) |
| documentazione utente | [docs/guide/stream.md](docs/guide/stream.md) |
| matrix e regole | [test-matrix.md](test-matrix.md), [AGENTS.md](AGENTS.md) |

## 11. Direzione approvata il 29 dicembre 2026

Per riprendere da zero, leggere AGENTS.md, §1, §8–12 e controllare `git status`.
Base `716a5b5`, che aggiunge i receipt UUIDv7 al lavoro del §10. L'utente ha
approvato l'implementazione dei tre interventi seguenti. Rimangono SQLite
WAL NORMAL, writer singolo, contratto wire, API e semantica del §1. Esclusi
cambio di motore, partizioni, sharding, cache applicative tra comandi.
Nessuna approvazione al commit. Le misure sotto riguardano **prototipi separati**.

1. Raggruppare le lease fresche di un fetch in una riga durevole per pagina
   con owner, connessione e deadline comuni, receipt indipendenti, key_id,
   intervallo, byte logici e seq per chiave. Scegliere la variante `small`
   che ammette anche una sola chiave. Limiti iniziali 8 pagine per epoch,
   128 chiavi e 1.024 eventi per pagina. Le chiavi occupate sono escluse
   dalla discovery. Un ACK completo può rimuovere un sottoinsieme della pagina.
   Per gli originali confermati oltre scanned_seq, marcare le seq in bitmap
   SQLite per epoch, blocchi di 2 KiB (16.384 seq), finestra 65.536 seq.
   Esempio A1 B1 A2 C1 A3, scansione ferma a B1, ACK di A1 A2 A3 marca
   3 e 5 lasciando disponibile C1. Oltre finestra usare la fence tradizionale.
   Se un altro fetch ha già attraversato il successore, rimetterlo in READY.
   Discovery e ack_floor devono saltare gli stessi bit. Conservare la macchina
   a stati relazionale per parziali, retry, DLS, recovery, retention e overflow.
   Espandere le lease interessate nella stessa transazione quando necessario.
   Validare blob, scadenze, credito, identità, epoch e schema. Nuovo schema
   incompatibile, senza migrazioni né ricreazione automatica dei dati.
2. Leggere testa e primo tratto della stessa chiave in ordine di key_pos
   da un cursore indicizzato, fino a 8 elementi nei limiti del budget.
   Riutilizzare i dati piccoli già letti. Mantenere vincoli di byte,
   equità a ticket, crescita round robin, limite replay e fallback per blob
   grandi. Evitare letture speculative illimitate.
3. Raggruppare internamente gli aggiornamenti pronti nello stesso turno
   degli SDK TS e Python senza aspettare chiavi lente. Nel prototipo Node
   setImmediate ha ridotto gli RPC da 8.686 a 6.074 per 60k eventi e tre
   gruppi. Il 41% degli RPC iniziali aveva un solo receipt. Verificare anche
   stop, rinnovi, fencing, reconnect e portabilità. Nessun parametro pubblico.

### Misure prima dell'integrazione

Apple M4 Pro, release, TCP loopback, DB fresco, 1 stream, ACK confermati da
tutti i gruppi, eventi sorgente/s. Client Go con 512 B, 100 messaggi, 32 per
chiave, 16 slot, 64 publisher singoli oppure 8 da 100. Orders con 5.000
ordini aperti e 6 eventi per nuovo ordine. Mediane di tre prove per base
e `bits` (pagine da 2 chiavi e bitmap). `range` aggiunge letture contigue
a bits, una sola prova esplorativa separata.

| carico | base | bits | range |
|---|---:|---:|---:|
| orders 1 gruppo | 31.701 | 40.762 | — |
| orders 3 gruppi | 18.584 | 31.233 | 32.917 |
| orders 10 gruppi | 7.450 | 16.326 | 19.899 |
| orders 20 gruppi | 3.726 | 8.556 | — |
| orders 3 gruppi × 4 membri | 15.697 | 26.527 | — |
| users Zipf 3 gruppi | 14.482 | 18.375 | — |
| 64 chiavi 3 gruppi | 35.424 | 38.249 | — |
| publish batch 3 gruppi | 28.463 | 50.771 | 58.318 |
| drain 3 gruppi | 37.830 | 82.772 | 98.774 |

Profilo separato su 40k eventi e 10 gruppi, 3.263 → 3.266 transazioni,
3.396 → 1.762 ms di esecuzione e 1.868 → 647 ms di commit.
Con l'SDK Node originale live, 3 gruppi, il solo bits migliora appena
del 3–4%. Il server small porta 16.045 → 25.297 eventi/s e con publish
da 100 passa da 22.569 a 36.673. Con client Node a flush differito su
entrambi i server, base → bits 16.606 → 26.610 e 26.843 → 49.091.
Questi effetti non sono additivi. Nessun dato sul combinato prima del lavoro.
Esiste un panic preesistente in connection.rs in teardown TCP per abort_all
seguito da join_all, riprodotto anche sulla base.

Archivio locale della ricerca in ~/Downloads/Nexo-Stream-716a5b5/
(Analisi.md, Esperimenti.zip, RIPRODUZIONE.md dentro lo zip). Patch alternative
rispetto alla base, raw JSONL e client Go e Node. Costruire copie separate con
target Cargo distinti per evitare riuso di artefatti. Verificare il combinato
con scripts/check.sh, stress Rust e dei due SDK, benchmark TCP e Node.

## 12. Implementazione dei punti 1–3 e misure integrate

Base `716a5b5`. Questo lavoro resta locale fino all'approvazione del commit.
Il punto 4 resta escluso. SQLite WAL NORMAL, un writer e un solo stream per
prova. Nessuna cache di stato tra comandi. Protocollo e API pubbliche invariati.
**Schema incompatibile**. Aprire una directory di test vuota. Il server
rifiuta i vecchi database stream senza migrarli né cancellarli.

### Come seguire il codice

I percorsi sotto sono in `src/brokers/stream/domain/`.

1. `storage.rs` definisce le nuove tabelle. In `recipes/fetch.rs` le prime
   assegnazioni di originali keyed entrano in `lease_pages` quando la pagina
   rientra nei limiti del §11. Anche una singola chiave è ammessa. Le altre
   assegnazioni usano le tabelle precedenti. `recipes/page.rs` codifica
   per chiave quattro interi big-endian a 64 bit (id, prima posizione, byte
   logici, conteggio), 16 byte di receipt e la lista delle seq a 64 bit.
   Il blob più grande è di 14.336 byte. La scansione delle lease aperte è
   limitata a otto pagine per epoch anche se lo stream ha milioni di chiavi.
2. `recipes/updates.rs` verifica il membro e seleziona i receipt della
   connessione con lease valida. Un ACK completo libera il credito e modifica
   solo le pagine coinvolte. Un rinnovo, un checkpoint parziale, un rilascio
   o un retry trasferisce la chiave nella macchina a stati di `key_lanes`
   nella stessa transazione. Una pagina può quindi svuotarsi in più richieste.
   Se un altro membro ha già superato il successore durante la lease,
   l'ACK lo rende READY. Nessun vincolo di completamento a livello di pagina.
3. `recipes/bits.rs` registra le conferme anticipate in `ack_blocks`. I blocchi
   toccati vivono in memoria per un singolo comando. Ogni blocco modificato
   viene scritto una volta. Se l'ultima seq è oltre la finestra, l'intera
   chiave usa il cursore tradizionale. `discovery.rs` e `membership.rs`
   consultano gli stessi bit. I blocchi superati vengono eliminati al cambio
   di blocco, a fine scansione o in retention. Il GC pulisce entrambi i tipi
   di riga su cancellazione dello stream e cambio di epoch.
4. Disconnessione, expiry e recovery espandono le pagine interessate prima
   di riusare le transizioni normali. La retention espande fino a otto pagine
   per passaggio e rinvia l'eliminazione del prefisso se la quota è esaurita.
   Retry, replay e DLS mantengono lo stato relazionale.
5. Il cursore `events_key_pos` legge testa e fino a sette successori per
   chiave nuova. La selezione applica ancora ticket, round robin e limiti di
   byte. Per chiavi e payload fino a 4 KiB si riusano i byte già letti,
   con al massimo 2 MiB di copie speculative per fetch e il limite della
   risposta. I valori rimanenti vengono caricati in blocco dopo la selezione.
   `publish.rs` recupera id e posizione della chiave nella stessa query.
   Finché `last_key_id = 0` non servono query sulle assegnazioni keyed.
6. Gli SDK raggruppano aggiornamenti pronti nel turno successivo del ciclo
   eventi. In TypeScript si usa `setImmediate` con fallback a `setTimeout`,
   in Python `asyncio.sleep(0)` con nuova verifica della sessione. Restano
   validi il limite del frame, il receipt per assegnazione e il drenaggio
   alla chiusura. I test unitari trattengono un callback e controllano
   esplicitamente quali conferme sono già partite in un singolo RPC.

### Misure TCP su un singolo stream

Apple M4 Pro a batteria, release, loopback, database e processo nuovi a ogni
prova. Mediane di tre esecuzioni per configurazione, alternando le versioni.
Le cifre contano eventi **sorgente** al secondo fino all'ultimo ACK di tutti
i gruppi. Un evento consegnato a dieci gruppi vale uno. Il client Go controlla
dimensioni, chiave, ordine per chiave, unicità, totale ed esito degli ACK.
Ogni prova verifica nel DB che la somma dei pending sia zero. Carichi del
§11, nessun lavoro simulato nel callback. Il drain esclude il publish.

| Client Go | Eventi | Base | Integrato | Variazione |
|---|---:|---:|---:|---:|
| Ordini, 1 gruppo | 60.000 | 32.069 | 42.308 | +32% |
| Ordini, 3 gruppi | 60.000 | 18.515 | 34.159 | +84% |
| Ordini, 3 gruppi × 4 membri | 60.000 | 15.843 | 29.286 | +85% |
| Ordini, 10 gruppi | 40.000 | 7.487 | 19.880 | +166% |
| Utenti Zipf, 3 gruppi | 60.000 | 14.337 | 17.783 | +24% |
| 64 chiavi, 3 gruppi | 60.000 | 35.240 | 44.837 | +27% |
| Keyless, 3 gruppi | 60.000 | 37.953 | 39.675 | +5% |
| Ordini, 3 gruppi, publish da 100 | 120.000 | 27.520 | 57.961 | +111% |
| Ordini, 3 gruppi, solo drain | 120.000 | 36.513 | 102.258 | +180% |

A saturazione su ordini con 3 gruppi e publish singoli, la mediana dei p99
da invio a ricezione passa da 1.539 a 1.041 ms. Include la coda accumulata.
Il p99 esclude il primo 10% degli id. Non è il tempo di risposta di un RPC.

### SDK ufficiali con callback asincrono, 3 gruppi

Stessa distribuzione degli ordini, oggetto JSON con id e stringa di 480
caratteri, un subscriber per gruppo. Si misura fino al completamento di
`stop()` dopo tutti i callback. La colonna intermedia usa il client di
`716a5b5` con il nuovo server. Il confronto TypeScript con il solo server
è una serie separata da tre prove. Le prove Go sugli stream con chiavi e le prove
TypeScript live precedono l'ultima esclusione delle query keyed sugli stream
interamente keyless. Il test TCP keyless e le misure Python la includono.

| SDK e publish | Eventi | Base | Solo server | Server + SDK |
|---|---:|---:|---:|---:|
| TS singoli | 60.000 | 16.241 | 25.859 | 28.041 |
| TS da 100 | 120.000 | 23.002 | 39.234 | 55.326 |
| Python singoli | 20.000 | 12.440 | 14.735 | 14.261 |
| Python da 100 | 40.000 | 21.037 | 27.060 | 26.641 |

Con TypeScript il rinvio degli ACK aggiunge circa l'8% sui singoli e il 41%
sui batch a parità di server. In Python il guadagno complessivo è del 15%
e del 27%. Viene dal server. Con callback immediati il solo rinvio Python
ha mediane inferiori del 3,2% e dell'1,5%, con variabilità tra le prove
superiore alla differenza. Le mediane delle richieste UpdateBatches sono
3.050 → 3.033 sui singoli e 2.067 → 2.065 sui batch a parità di server.
In Python la creazione di un task di invio raggruppava già i callback pronti.

Una seconda prova Python alterna callback immediati e callback che cedono
un turno con `await asyncio.sleep(0)`. Stesso server nuovo, 30.000 eventi
sorgente sul carico ordini, 3 gruppi, publish da 100, tre prove alternate.
La mediana passa da 18.860 a 20.447 eventi/s (+8,4%). Gli RPC UpdateBatches
scendono da 5.041 a 3.814 (−24%) e quelli con un solo receipt da 189 a 13.
Terrei il rinvio anche in Python per callback con durate diverse. Questa
prova simula una sospensione brevissima, senza I/O esterno.

### Stress del repository

Una prova release per revisione, in ordine base → integrato. Le righe SDK
misurano stream keyless. Il test manager Rust salta il TCP. Per il drain la
pubblicazione è già terminata prima di avviare il cronometro.

| Carico | Base | Integrato |
|---|---:|---:|
| Rust pipeline, 4 gruppi, 64 chiavi | 10.996 | 11.893 |
| Rust pipeline, 4 gruppi, keyless | 12.639 | 15.435 |
| Rust pipeline, 1 gruppo, 1 chiave | 8.892 | 9.873 |
| Rust drain, 1 chiave, 1 evento per batch | 8.145 | 8.029 |
| Rust drain, 64 chiavi, fino a 32 eventi per batch | 567.671 | 932.172 |
| Rust drain keyless, conferme aggregate | 187.640 | 181.213 |
| Rust publish da 100, 20.000 chiavi, 4 gruppi | 189.265 | 213.823 |
| TypeScript subscribe + ACK | 110.560 | 110.612 |
| Python subscribe + ACK | 66.027 | 70.821 |
| TypeScript publish concorrente / batch / sequenziale | 161.737 / 798.719 / 15.778 | 158.564 / 753.750 / 14.635 |
| Python publish concorrente / batch / sequenziale | 48.153 / 396.758 / 8.459 | 49.134 / 405.115 / 8.499 |

Il costo per singola query conta. Sul drain Rust a 64 chiavi si passa da
0,187 a 0,094 istruzioni SQL per evento. Nella pipeline a 64 chiavi e 4
gruppi il numero sale da 15,95 a 18,15 mentre il throughput cresce dell'8%.
Il percorso nuovo sostituisce anche scritture indicizzate con letture brevi.
Sul keyless una prima prova aveva perso il 5% nella pipeline a 4 gruppi.
Evitare il lavoro keyed finché nessuna chiave è mai stata pubblicata ha
ridotto le istruzioni da 11,64 a 8,24 per evento contro 9,81 della base.
Il drain keyless resta sotto del 3,4% in questa singola prova. Anche il
publish isolato TS è sceso. Servono ripetizioni per attribuire queste
differenze, specialmente per il publish che non invia ACK di consumo.

### Verifiche e riproduzione

- Nuovo scenario `stream_interleaved_key_confirmations` nella matrice e nei
  tre linguaggi. Una chiave resta ferma, le altre completano tre giri e
  la prima riparte in ordine. Parità 188/188 Rust e 143/143 per ciascun SDK.
  Codegen allineato, controlli dei tipi TS e Python superati.
- Rust completo superato, incluso Stream con 79 test d'integrazione.
  Dopo aver aggiunto anche la prova di saturazione delle otto pagine,
  `cargo test --lib brokers::stream` supera 65 test. Inclusi rollback,
  confini dei blocchi e della finestra, lease corrotta, restart con ACK
  anticipati, retention su nove gruppi, passaggio da keyless a keyed con
  payload sopra e sotto la soglia. Clippy termina con warning preesistenti.
- Rettifica della ricerca iniziale. Il conteggio di 60 test superati
  attribuito al prototipo `small` non è affidabile per il riuso della
  directory target tra prototipi. Alla prima esecuzione integrata tre test
  presupponevano una riga di `key_lanes` anche per le lease singole. Ora
  controllano esplicitamente bitmap, percorso relazionale dopo un checkpoint
  parziale e rollback della pagina con i crediti. I numeri del §12 usano
  eseguibili distinti e prevalgono su quelli esplorativi.
- `scripts/check.sh` si ferma su cinque test Pub/Sub TypeScript (298
  passati). La suite Python eseguita separatamente riporta tre errori
  Pub/Sub e 195 test passati. Tutti gli errori sono riprodotti su
  `716a5b5`. Riguardano replay retained con pattern sovrapposti, stop dal
  proprio callback e chiusura alla disconnessione, più due test unitari TS
  per timeout di SUB e fallimento della reiscrizione. Rimangono anche i
  panic di teardown TCP menzionati al §11. Nessuna modifica a Pub/Sub o
  al trasporto. Nessun errore nelle suite Stream.
- In `~/Downloads/Nexo-Stream-716a5b5/Risultati-integrati.zip` si trovano
  `INTEGRATO.md`, la patch completa rispetto a `716a5b5`, i tre client,
  i runner e le serie grezze. L'archivio è esterno al repository.
  Per i test di regressione all'interno del repo, usare i comandi di
  AGENTS.md filtrando `stream::bench_stream_` in Rust, `STREAM -` in
  Vitest e `-k stream` in pytest.

## 13. Log a blocchi e stato dei gruppi in memoria

Sostituisce il modello D. SQLite e WAL NORMAL restano; il writer unico è diventato
uno per shard (§14). Protocollo
e API pubbliche invariati. **Schema incompatibile**: il database porta un numero
di versione e il broker si rifiuta di partire se non corrisponde.

### L'idea

Prima ogni evento e ogni passo di consegna erano righe: con 3 gruppi si
arrivava a circa 18 istruzioni SQL per evento. Ora su disco resta solo ciò che
serve dopo un crash.

```
            RAM                                  SQLITE
 publish ─────────────────────────────►  blocks   una riga per commit e stream
                                                  [ A1 B1 A2 – C1 ]
            ┌─ stato del gruppo ─┐
 fetch  ◄───┤ chiavi pronte      │
            │ lease, membri      │
 ack    ───►│ eventi irrisolti   ├───►  groups   una riga per gruppo
            └────────────────────┘                watermark 7, teste: B1 C1
                                         faults   una riga per chiave con
                                                  fallimenti o DLS
```

- **Blocco**: tutti gli eventi di un commit, chiavi mescolate. Non è una
  partizione: è solo il modo in cui il disco li impacchetta.
- **Corsia** (`Lane`): gli eventi irrisolti di una chiave in un gruppo. È
  assegnata a un consumer per volta, da qui l'ordine per chiave. Un evento senza
  chiave è una corsia da solo.
- **Watermark e teste**: fin dove il gruppo ha letto, e il primo evento
  irrisolto di ogni corsia. Un evento già letto è irrisolto se e solo se la sua
  chiave ha una testa che non lo segue. Per questo basta una riga piccola.

### Regole che tengono in piedi il disegno

1. Un blocco diventa visibile solo dopo il suo commit.
2. Un ack agisce subito in RAM (la chiave si libera), ma la risposta parte dopo
   il commit della riga del gruppo.
3. Se quel commit fallisce, la RAM del gruppo si butta e si ricarica dal disco.
   I consumer ricevono FENCED e rientrano; gli eventi tornano.
4. Solo il writer modifica il catalogo e scarica i gruppi dalla memoria.
5. Un gruppo legge in anticipo al massimo 8 MB: la finestra deve stare nella
   cache, altrimenti ogni pagina rilegge dal disco gli stessi blocchi. La
   scansione legge 1 MB per volta, una pagina solo i blocchi che le servono.
6. La retention è esatta al singolo evento. Prima sposta in avanti le teste di
   tutti i gruppi, poi cancella i blocchi interamente scaduti a piccole fette.

### Cosa è cambiato per chi usa il broker

- Un riavvio del broker non consuma più un tentativo di consegna.
- Un evento scaduto mentre è in lavorazione si può ancora confermare.
- Gli eventi irrisolti occupano 16–32 byte di RAM per gruppo, anche quelli in
  coda dietro una chiave ferma o in DLS. Il limite è la retention dello stream.

### Mappa del codice

In `src/brokers/stream/`:

| file | responsabilità |
|---|---|
| `manager.rs` | API pubblica; fetch e ack lavorano in RAM sul task del chiamante |
| `worker.rs` | tutto ciò che scrive: fonde un batch in un blocco per stream e una riga per gruppo |
| `domain/block.rs` | formato di un blocco |
| `domain/log.rs` | cache dei blocchi recenti e letture a freddo su connessione dedicata |
| `domain/delivery/` | stato di un gruppo: nessun SQL, nessun I/O; `snapshot.rs` lo salva e lo ricostruisce |
| `domain/group.rs` | lock sullo stato, caricamento, percorso di fetch |
| `domain/progress.rs` | righe `groups` e `faults` |
| `domain/storage.rs` | schema, blocchi, retention |

### Misure

Prima = `b81095f`. MacBook M4 Pro, 30 dicembre 2026, stesse condizioni per i due
binari. Ogni evento è contato una volta sola, non una per gruppo.

**Broker via TCP** (mediana di 3; payload 512 B, 5.000 chiavi, 8 publisher con
batch da 100, limiti di fetch degli SDK, ordine per chiave verificato):

| carico | prima ev/s | dopo ev/s | |
|---|---:|---:|---:|
| solo publish | 112.560 | 909.742 | 8,1× |
| 1 gruppo | 68.761 | 364.291 | 5,3× |
| 1 gruppo, senza chiave | 108.036 | 362.802 | 3,4× |
| 3 gruppi | 63.581 | 227.308 | 3,6× |
| 10 gruppi | 31.730 | 88.223 | 2,8× |
| 3 gruppi × 4 consumer | 66.105 | 258.264 | 3,9× |
| arretrato già scritto, 1 gruppo | 171.110 | 496.836 | 2,9× |
| arretrato, 5 gruppi, chiavi casuali | 56.952 | 223.796 | 3,9× |
| arretrato, 16 gruppi in punti diversi | 14.494 | 38.053 | 2,6× |
| arretrato 10 KB, 1 gruppo, chiavi casuali | 38.062 | 61.487 | 1,6× |
| arretrato 10 KB, 5 gruppi, chiavi casuali | 19.554 | 23.855 | 1,2× |
| un evento per richiesta, 64 in volo | 35.817 | 41.526 | 1,2× |

Con 10 KB il tetto è la banda: 5 gruppi × 24.000 × 10 KB sono circa 1,2 GB/s.
Un evento per richiesta è limitato dai viaggi di rete, non dal broker: chiamando
il manager direttamente si passa da 211.094 a 531.783 ev/s.

**SDK ufficiali** (mediana di 3 prove alternate, 50.000 eventi senza chiave):

| carico | TS prima | TS dopo | Python prima | Python dopo |
|---|---:|---:|---:|---:|
| subscribe + ack | 119.824 | 320.704 | 72.862 | 101.289 |
| publish batch 100 | 1.095.363 | 1.940.746 | 419.616 | 430.836 |
| publish sequenziale | 9.316 | 10.866 | 6.023 | 6.871 |
| publish, 50 in volo | 37.715 | 37.787 | 29.805 | 29.495 |

**Chiave bloccata**: 1 milione di eventi, 300.000 su una chiave il cui callback
non termina mai. Le altre chiavi scorrono a 213.000 ev/s, la RAM del server
cresce di 15 MB. Dopo un `kill -9` il primo evento arriva 12 ms dopo il
subscribe.

**Spegnimento brutale**: 120 `kill -9` sotto carico (3 semi) con retry, release e
lease scadute. Nessun evento confermato perso, nessun ack confermato riconsegnato,
nessun sorpasso dentro una chiave.

Resta da fare, su una macchina con Docker: il confronto con NATS e Queen in
`benches/`.

## 14. Quattro database per stream e code

SQLite ammette un solo writer per file, e quel writer era il collo di bottiglia
di entrambi i broker. Ora il nome della risorsa sceglie uno di quattro file.

```
 STREAM  shard-N ─┬─ writer   publish, ack
                  └─ lettore  solo ciò che non è più in cache

 CODA    shard-N ─── writer   push, consume, ack: sono tutte scritture
```

La cache dei blocchi resta una sola per tutti gli shard. Gli id del database si
ripetono da un file all'altro, quindi la cache usa un id proprio di ogni log e
le connessioni ricordano i gruppi per nome.

### Quanti shard

Docker su MacBook M4 Pro, 30 dicembre 2026, broker su 4 CPU, nomi realistici
diversi a ogni prova, mediana di 5, migliaia di messaggi al secondo. La colonna
"1" è `da34a32`, cioè prima anche delle altre ottimizzazioni dello stesso giorno.

| carico | 1 | 4 | 8 | 16 |
|---|---:|---:|---:|---:|
| 8 code, solo push | 396 | 907 | 916 | 1.047 |
| 8 code, ciclo completo | 86 | 188 | 202 | 224 |
| 64 code, ciclo completo | 91 | 211 | 237 | 254 |
| 8 stream, solo publish | 850 | 1.962 | 2.047 | 2.333 |
| 8 stream, 1 gruppo | 636 | 1.084 | 1.120 | 1.129 |
| 8 stream, 3 gruppi | 487 | 726 | 698 | 739 |

Quattro è il punto oltre il quale si guadagna poco; su macOS otto è più lento di
quattro. Con due sole CPU quattro shard non peggiorano nessun carico. Cambiare
numero sposta le risorse in altri file: serve una nuova versione dello schema.

Uno stream che riceve 1,5 milioni di eventi non rallenta più un publish su un
altro shard: mediana da 2,27 a 0,11 ms, p99 da 29,5 a 1,0 ms.

### Un lettore separato dentro lo shard

Prove con quattro shard, una connessione contro writer + lettore.

- **Stream: sì, ma conta poco.** Otto stream che rileggono arretrato dal disco
  passano da 386 a 457 mila eventi al secondo, e il p99 di chi pubblica nel
  frattempo da 1,19 a 0,83 ms. Con uno stream solo, o quando anche le
  pubblicazioni sono al massimo, è un pareggio. Più lettori per shard non
  aggiungono nulla.
- **Code: no.** Consumare è già una scrittura. La sola ricerca dei messaggi
  occupa tra il 4 e il 9% del tempo del writer: è il massimo che si potrebbe
  togliere.

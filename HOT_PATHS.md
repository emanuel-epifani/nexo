# Nexo · Ottimizzazioni comuni alle RPC

29 dicembre 2026 · Base `ed2426a` · Prototipi misurati in copie temporanee. Nessuna modifica applicata al prodotto.

## Decisione proposta

**Partirei solo dalla selezione dell’encoder Python.** La tabella generata restituisce la stessa funzione per tutte le 37 operazioni. Eliminare la ricerca con regex ha migliorato il throughput del 4,9–9,1% sui quattro comandi provati, senza cambiare i byte inviati o la gestione del socket.

Ho scomposto le sette proposte iniziali in dodici interventi valutabili separatamente. Considero «quasi gratis» una modifica locale che lascia invariati formato wire, ordine delle operazioni, regole di invio, gestione degli errori e timeout. Una cache è accettabile se ha un limite fisso e non trattiene dati delle RPC.

| Quanti | Valutazione | Decisione |
|---:|---|---|
| 1 | Rischio basso e beneficio ripetibile | Proporre la sola selezione dell’encoder Python come primo commit di codice |
| 5 | Rischio basso, beneficio incerto | Tenere in lista la cache Python e quattro semplificazioni TypeScript |
| 1 | Problema di memoria confermato | Trattare il ciclo di vita dei task Rust come correzione separata |
| 5 | Più casi limite o beneficio insufficiente | Rinviare i tre interventi sul framing e i due sul batching TCP |

Procederei solo quando il rischio è basso e il guadagno si ripete nelle prove.

## Le sei modifiche a rischio basso

Ogni riga è una modifica autonoma. Le prime due riguardano [la sessione Python](sdk/py/nexo/session.py#L124), le altre [la sessione TypeScript](sdk/ts/src/session.ts#L296). Nessuna richiede modifiche al server, all’altro SDK, al protocollo o alle guide pubbliche.

| ID | Modifica isolata | Perché il rischio è basso | Caso da preservare |
|---|---|---|---|
| P1 | Usare `_wc.TYPE_ENCODERS[type(request).__name__]` al posto di regex e `getattr` | La tabella esiste già e identifica la stessa funzione per ogni richiesta generata | Includere `SessionHello` e `StreamServicePublishRequest`, che hanno nomi particolari |
| P2 | Memorizzare il metodo al primo accesso in `_UnaryStub.__getattr__` | Al massimo 36 metodi per sessione, distribuiti fra i quattro stub | Il metodo deve usare la sessione corrente dopo la riconnessione, senza conservare socket, richiesta o timeout |
| T1 | Se il buffer di ricezione è vuoto, usare direttamente il chunk | Il percorso di ricomposizione resta identico quando ci sono byte residui | Un frame può attraversare più chunk e uno stesso chunk può contenere più frame |
| T2 | Leggere l’header con `new Cursor(this.buffer)` | Il decoder generato legge esattamente 11 byte dopo il controllo della lunghezza | Conservare la vista limitata al singolo body, così il suo decoder non può leggere il frame successivo |
| T3 | Passare `meta` a `waiter.resolve(body, meta)` | Rimuove la proprietà privata `_meta` aggiunta al Buffer e il relativo cast | Una risposta di errore deve conservare classe, messaggio e dettagli anche tra risposte fuori ordine |
| T4 | Eliminare il primo `pending.delete` in `onData` | `resolve` esegue già `cleanup()` in modo sincrono prima della decodifica | Rimuovere la richiesta anche in caso di errore, ignorare le risposte tardive e lasciare intatti timeout e cancellazione |

### Misure con una modifica alla volta

Mediane in operazioni al secondo. Ogni variante riparte dal codice originale del rispettivo SDK. Le percentuali confrontano le mediane all’interno della stessa serie.

| Python · 3 esecuzioni | Store SET | Queue PUSH | Stream PUBLISH | PubSub PUBLISH |
|---|---:|---:|---:|---:|
| Base | 60.784 | 52.200 | 48.657 | 53.520 |
| **P1 · Encoder** | **66.335 (+9,1%)** | **54.739 (+4,9%)** | **51.671 (+6,2%)** | **56.439 (+5,5%)** |
| P2 · Cache dei metodi | 61.487 (+1,2%) | 52.815 (+1,2%) | 49.684 (+2,1%) | 53.358 (−0,3%) |

Per P1, su ciascun comando anche il risultato più basso delle tre prove supera il migliore della base. Per P2 le misure si sovrappongono su tre comandi su quattro. Rivaluterei P2 dopo aver integrato e misurato P1.

| TypeScript · 5 esecuzioni | Store SET | Queue PUSH | Stream PUBLISH | PubSub PUBLISH |
|---|---:|---:|---:|---:|
| Base | 222.028 | 178.281 | 170.991 | 230.898 |
| T1 · Chunk diretto | 218.849 (−1,4%) | 161.571 (−9,4%) | 171.702 (+0,4%) | 251.193 (+8,8%) |
| T2 · Cursore sull’header | 215.901 (−2,8%) | 165.730 (−7,0%) | 168.893 (−1,2%) | 230.333 (−0,2%) |
| T3 · Meta separato | 214.323 (−3,5%) | 161.606 (−9,4%) | 168.971 (−1,2%) | 235.064 (+1,8%) |
| T4 · Singola rimozione | 225.648 (+1,6%) | 178.093 (−0,1%) | 174.322 (+1,9%) | 245.320 (+6,2%) |

La base TypeScript ha oscillato da 181.613 a 231.176 SET/s e da 189.261 a 263.508 PUBLISH/s PubSub. Con questa variabilità nessuna delle quattro prove dimostra un vantaggio stabile. Se si riprende il lavoro, ripetere prima T4 con carico macchina stabile e prove più lunghe.

### Verifiche svolte sui prototipi

- **Python.** Per ciascuna delle 37 operazioni di [protocol.json](protocol.json) ho verificato l’identità della funzione restituita dai due percorsi. P1 e P2 hanno superato separatamente i tre test di riconnessione per PubSub, Queue e Stream.
- **TypeScript.** Ogni variante ha superato la compilazione e una prova con socket simulato. Una sequenza di 89 byte includeva un errore tipizzato, un push PubSub, una risposta vuota e una binaria, con risposte fuori ordine. Ho provato tutti i 90 punti di divisione e la consegna byte per byte, poi una cancellazione con risposta tardiva.
- **Limiti.** Sono verifiche mirate. Restano da eseguire il gate completo su ogni modifica candidata e le prove con payload grandi, client lenti e carico prolungato.

## Correzione separata · memoria del server

In [connection.rs](src/transport/tcp/connection.rs#L129) il server aggiunge al `JoinSet` un task per ogni richiesta eseguita fuori dal ciclo di lettura. Raccoglie i risultati solo alla chiusura del socket. Anche dopo aver inviato la risposta, il set conserva il task completato. Il problema riguarda soprattutto Queue e Stream. Store e PubSub seguono il [percorso inline](src/transport/tcp/dispatch.rs#L83).

**R1 · Raccogliere i task completati durante la sessione.** Ho confrontato due esecuzioni per variante sulla stessa operazione `stream.exists` per uno stream assente, con una connessione persistente, 50 worker e 5.000 richieste di riscaldamento. La tabella riporta gli intervalli della crescita della memoria residente del processo server rispetto alla fine del riscaldamento.

| RPC aggiuntive | Base | Prototipo con `try_join_next()` prima dello spawn |
|---:|---:|---:|
| 25.000 | 67,33–67,45 MiB | 0,39–0,64 MiB |
| 50.000 | 134,27–134,44 MiB | 0,42–0,69 MiB |
| 75.000 | 201,27–201,42 MiB | 0,66–0,80 MiB |
| 100.000 | 268,23–268,38 MiB | 0,73–0,89 MiB |

**Rischio medio.** Il prototipo dimostra la causa della crescita, ma scarta gli esiti e lascia l’ultimo gruppo di task nel set fino al prossimo spawn o alla chiusura. Una correzione deve osservare gli errori dei task, distinguere le cancellazioni attese dai panic e continuare a servire letture e scritture. Oggi [il teardown](src/transport/tcp/connection.rs#L149) chiama `abort_all()` seguito da `join_all()`, che in Tokio 1.55 può generare un panic per un task cancellato.

Per chi mantiene connessioni aperte a lungo, R1 è la correzione più urgente. Prima di integrarla verificherei memoria a riposo dopo un picco, long poll interrotto, disconnessione con richieste in volo e riuso della sessione. La raccolta dei task finiti lascia invariato il numero di richieste ancora in esecuzione. Un eventuale limite alla concorrenza sarebbe una decisione distinta.

## Cinque interventi da rinviare

| ID | Proposta | Rischio e motivo del rinvio |
|---|---|---|
| F1 | [Python](sdk/py/nexo/session.py#L60) · Generare uno `struct.Struct` per l’header, usare `pack_into` e `unpack` | Medio. Preservare la validazione di versione e tipo prima di leggere il body, gli errori per header malformato e la durata del buffer consegnato al trasporto |
| F2 | [TypeScript](sdk/ts/src/session.ts#L389) · Scrivere header e body nello stesso writer | Medio. Riservare lo spazio iniziale anche quando il buffer cresce, inizializzare tutti gli 11 byte e verificare body vuoti e grandi. Beneficio individuale ancora da isolare |
| F3 | [Rust](src/transport/tcp/codec.rs#L81) · Leggere l’header da una slice e scriverlo nel buffer finale | Guadagno insufficiente. Mantenere i controlli su frame incompleti, tipo e dimensione. Il codice specializzato nel generatore richiede manutenzione |
| B1 | [TypeScript](sdk/ts/src/session.ts#L440) · Usare `socket.cork()` con più RPC pendenti e `uncork()` al tick successivo | Cambia il momento dell’invio. Verificare cancellazione e chiusura prima del flush, riconnessione su un socket diverso, backpressure e picchi di memoria con frame grandi |
| B2 | [Rust](src/transport/tcp/connection.rs#L156) · Raccogliere fino a 64 frame già pronti con `recv_many`, poi `feed` e `flush` | Libera più posti alla volta nel canale di uscita. Verificare lettori lenti, memoria occupata, ultimo frame isolato, errori di scrittura e convivenza di push e risposte. Peggiora B1 nella prova combinata |

Se si riprendono F1–F3, derivare il layout da [protocol.json](protocol.json) tramite [gen-wire.mjs](scripts/gen-wire.mjs). Conservare la versione wire 12 e verificare le fixture byte per byte.

### Misure esplorative precedenti

Questa serie ha una base separata e tre esecuzioni per configurazione. Il batching raggruppa le scritture di frame indipendenti. Ogni RPC conserva il proprio correlation ID. Le righe combinate servono a mostrare le interazioni fra interventi.

| TypeScript · ops/s | Store SET | Queue PUSH | Stream PUBLISH | PubSub PUBLISH |
|---|---:|---:|---:|---:|
| Base | 216.924 | 174.866 | 172.315 | 242.535 |
| B1 · Solo SDK adattivo | 384.233 | 220.088 | 208.285 | 456.700 |
| B2 · Solo server | 231.228 | 186.755 | 180.952 | 256.750 |
| B1 + B2 | 313.498 | 217.555 | 207.176 | 412.703 |
| F2 insieme a T1–T4 | 235.532 | 185.896 | 179.102 | 257.458 |

B1 ha dato i guadagni più alti, dal 21% all’88%. In una prova separata il GET concorrente è passato da 255.114 a 444.187 ops/s e il SET sequenziale da 49.869 a 49.879. Applicare `cork()` anche alla singola richiesta aveva invece ridotto il SET sequenziale da 48.317 a 47.150 ops/s. B1 resta interessante se si accetta di verificare i casi limite del trasporto.

| Python · ops/s | Store SET | Queue PUSH | Stream PUBLISH | PubSub PUBLISH |
|---|---:|---:|---:|---:|
| Base | 60.020 | 51.865 | 48.791 | 53.423 |
| P1 + P2 | 68.984 | 56.824 | 53.826 | 58.743 |
| P1 + P2 + F1 | 79.356 | 65.653 | 61.423 | 67.518 |

Il +26–32% Python appartiene all’intero gruppo. Il +4–9% del primo prototipo TypeScript comprende il writer e tutte le modifiche alla ricezione. Per F3, in un ulteriore confronto dedicato con il client TS originale, le variazioni sono state +1,4% SET, −2,2% PUSH, −2,4% Stream e −0,8% PubSub. Le percentuali di prove diverse non si sommano.

## Metodo e prossimi commit

Server Rust in release, macOS arm64, TCP locale, un client e dati temporanei nuovi per esecuzione. Node 24.22.2, Python 3.13.2, toolchain Rust 1.100. Le prove usano i casi esistenti di [Vitest](sdk/ts/tests/stress/test-stress.test.ts) e [pytest](sdk/py/tests/stress/test_stress.py) con 50.000 operazioni, 50 worker, payload piccoli e publish PubSub senza subscriber. Il SET sequenziale usa 100.000 operazioni. Nelle misure isolate l’ordine delle varianti ruota a ogni giro. I risultati descrivono questi carichi e non consentono di stimare il guadagno di ogni comando.

Per ripetere il confronto, eseguire prima sulla base e poi con una sola modifica, alternando le versioni. Eseguire i due SDK in serie sulla porta di test libera. Gli stress [Rust](tests/stress_tests/main.rs) chiamano i manager direttamente e servono come controllo per i broker.

```bash
(cd sdk/py && .venv/bin/python -m pytest -q -s tests/stress/test_stress.py \
  -k 'test_store_set_concurrent or test_queue_push_concurrent or test_stream_publish_concurrent or test_pubsub_publish_concurrent')
(cd sdk/ts && npm test -- --reporter=verbose tests/stress/test-stress.test.ts \
  -t ' - (SET|PUBLISH|PUSH) - concurrent workers')
```

1. **Documento.** Proposta di commit `docs: assess shared rpc hot paths and benchmark isolated changes`. Includere solo questo file.
2. **Prima modifica candidata.** Proposta di commit `perf(sdk-py): use generated request encoder lookup`. Limitarsi a P1. Conservare il percorso di scrittura esistente, rimuovere l’helper e l’import `re` inutilizzati. Lasciare P2 per una valutazione successiva.
3. **Per ciascuna modifica.** Verificare gli scenari interessati, dichiarando prima in [test-matrix.md](test-matrix.md) eventuali nuovi comportamenti. Misurare prima e dopo, riportare i risultati e i limiti, eseguire [scripts/check.sh](scripts/check.sh) e chiedere approvazione per quel singolo commit. Usare il commit approvato come base del confronto successivo.

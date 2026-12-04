# Tema 1 APD

**Student:** Costache Ovidiu-Stefan

## Arhitectura solutiei:

`Tema1` porneste 3 grupuri de thread-uri. Agentii `OrderWorker` citesc comenzile si trimit sarcinile pentru produsele lor. Lucratorii `WarehouseWorker` preiau sarcinile, marcheaza produsele ca expediate si le pun pe rampa. Curierii `CourierWorker` preiau loturi de pe rampa si inregistreaza finalizarea curselor. Fiecare nivel are `min(P, nr de procesoare disponibile JVM)` thread-uri. Cele 3 grupuri sunt pornite o singura data si refolosite in toate valurile.

## Citirea comenzilor si indexarea produselor

Agentii cauta in paralel inceputurile de linii din `orders.txt`, fiecare intr-un interval propriu de octeti. Cand toti agentii ajung la prima bariera (`CyclicBarrier`), actiunea barierei reuneste pozitiile gasite si atribuie fiecarui agent un segment de linii consecutive. Diferenta dintre oricare doi agenti este de cel mult o comanda. Fiecare agent citeste apoi in paralel doar liniile care i-au fost atribuite.

Pentru comenzile proprii cu cel putin un produs, agentul construieste un index local de forma ID comanda -> lista de ID-uri de produs, intr-o singura parcurgere a fisierului `order_products.txt`. Liniile identice se pastreaza ca bucati distincte. Produsele comenzilor goale sau inexistente sunt ignorate, iar dimensiunea fiecarei liste este verificata fata de numarul declarat in comanda.

## Sarcinile si confirmarea expedierii

In valul curent, agentul creeaza cate un `ProductTask` pentru fiecare bucata din comanda pe care o proceseaza si il pune in coada comuna `WarehouseTaskQueue`. Daca coada este goala si deschisa, lucratorii asteapta cu `wait()`. Fiecare sarcina este extrasa prin `take()` de un singur lucrator, astfel incat mai multi lucratori pot procesa in paralel produse din aceeasi comanda. Lucratorul pregateste eticheta, scrie imediat linia in `order_products_out.txt`, depune produsul pe rampa si il inregistreaza in statistici.

Fiecare comanda are un semafor initializat cu 0, comun tuturor sarcinilor ei. Dupa ce scrie produsul, il pune pe rampa si actualizeaza statistica, lucratorul apeleaza `release()`. Agentul apeleaza `acquire()` de cate ori are produse in comanda. Dupa ultima confirmare scrie imediat comanda in `orders_out.txt`, actualizeaza statistica si trece la urmatoarea comanda din val.

## Rampa, curierii si trecerea intre valuri

`LoadingRamp` este un monitor cu o capacitate de 20 de produse. Lucratorii asteapta cu `wait()` cand rampa este plina, iar curierii asteapta pana cand exista un lot disponibil. Extragerea lotului se face intr-o singura operatie sincronizata, care elibereaza locuri pe rampa si notifica thread-urile aflate in asteptare prin `notifyAll()`. In timpul productiei pleaca loturi de exact 10 produse. Dupa inchiderea productiei se preiau loturile pline ramase, iar eventualul rest de 1-9 produse pleaca intr-o singura cursa. Fiecare `Trip` pastreaza o copie nemodificabila a lotului si ramane in evidenta rampei pana cand curierul apeleaza `finishTrip()`.

Valurile ruleaza in ordinea EXPRESS, STANDARD, ECONOMY. La a doua bariera (`CyclicBarrier`) participa agentii si thread-ul `main`, de aceea numarul de participanti este `workerCount + 1`. Cand trec de primul `await()`, toti agentii au terminat de scris comenzile din val. Apoi `main` inchide productia, asteapta golirea rampei si terminarea curselor active si deschide valul urmator, daca exista. Al doilea `await()` le permite agentilor sa continue. Si agentii fara comenzi in val asteapta de ambele dati.

La final, `main` opreste rampa, asteapta terminarea agentilor si inchide coada. Lucratorii se opresc cand `take()` intoarce `null`, adica atunci cand coada este inchisa si goala. Curierii se opresc cand `takeTrip()` intoarce `null`, dupa oprirea rampei.

## Fisiere, statistici si rapoarte

Fiecare fisier de expediere are propriul `ShipmentWriter`, care sincronizeaza scrierea si apeleaza `flush()` dupa fiecare linie. `ShipmentStatistics` sincronizeaza actualizarea contoarelor de comenzi si produse pe val si adaugarea ID-urilor expediate in lista folosita de raport. Numarul curselor finalizate este actualizat in `finishTrip()`, sub monitorul rampei, iar `main` il preia la inchiderea fiecarui val.

Dupa terminarea celor 3 grupuri, `ShipmentStatistics` foloseste un `ForkJoinPool` pentru a construi, in afara metodei `main`, continutul celor doua fisiere finale. `stats_out.txt` contine cate o linie pentru fiecare val, inclusiv pentru valurile goale. Pentru `raport_out.txt`, clasa `FrequencyTask` extinde `RecursiveTask`, imparte lista de produse expediate in intervale si combina frecventele partiale prin `fork()` si `join()`. Raportul pastreaza cel mult 5 produse, ordonate descrescator dupa numarul de bucati si alfabetic dupa ID la egalitate. Paralelismul si `maximumPoolSize` sunt ambele setate la numarul de workeri ai unui nivel, astfel incat pool-ul nu poate depasi limita `P` de thread-uri.

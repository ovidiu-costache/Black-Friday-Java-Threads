# Tema 1 APD

**Student:** Costache Ovidiu-Stefan

## Arhitectura solutiei:

`Tema1` porneste 3 grupuri de thread-uri. Agentii `OrderWorker` citesc comenzile si trimit sarcinile pentru produsele lor. Lucratorii `WarehouseWorker` preiau sarcinile, marcheaza produsele ca expediate si le pun pe rampa. Curierii `CourierWorker` preiau loturi de pe rampa si inregistreaza finalizarea curselor. Fiecare nivel are `min(P, nr de procesoare disponibile JVM)` thread-uri. Cele 3 grupuri sunt pornite o singura data si refolosite in toate valurile.

## Citirea comenzilor si indexarea produselor

Agentii cauta in paralel inceputurile de linii din `orders.txt`, fiecare intr-un interval propriu de octeti. Cand toti agentii ajung la bariera de repartizare de tip `WorkerFailure.Barrier`, actiunea barierei reuneste pozitiile gasite si atribuie fiecarui agent un segment de linii consecutive. Diferenta dintre oricare doi agenti este de cel mult o comanda. Fiecare agent citeste apoi in paralel doar liniile care i-au fost atribuite.

Pentru comenzile proprii cu cel putin un produs, agentul construieste un index local de forma ID comanda -> lista de ID-uri de produs, intr-o singura parcurgere a fisierului `order_products.txt`. Liniile identice se pastreaza ca bucati distincte. Produsele comenzilor goale sau inexistente sunt ignorate, iar dimensiunea fiecarei liste este verificata fata de numarul declarat in comanda.

## Sarcinile si confirmarea expedierii

In valul curent, agentul creeaza cate un `ProductTask` pentru fiecare bucata din comanda pe care o proceseaza si il pune in coada comuna `WarehouseTaskQueue`. Daca coada este goala si deschisa, lucratorii asteapta cu `wait()`. Fiecare sarcina este extrasa prin `take()` de un singur lucrator, astfel incat mai multi lucratori pot procesa in paralel produse din aceeasi comanda. Lucratorul pregateste eticheta, scrie imediat linia in `order_products_out.txt`, depune produsul pe rampa si il inregistreaza in statistici. 

Agentul afla ca toate produsele au fost procesate printr-un `Semaphore(0)` propriu comenzii, transmis tuturor sarcinilor ei. Lucratorul apeleaza `release()` o singura data pe sarcina, dupa scrierea liniei, depunerea produsului pe rampa si actualizarea statisticii. Dupa ce a pus in coada toate sarcinile comenzii, agentul apeleaza `WorkerFailure.awaitProducts()`, care ia cate un permis cu `Semaphore.acquire()` pentru fiecare bucata si verifica dupa fiecare permis daca expedierea a fost anulata. Dupa ultimul permis, agentul scrie comanda in `orders_out.txt`, actualizeaza statistica si trece la urmatoarea comanda din val.

## Rampa, curierii si trecerea intre valuri

`LoadingRamp` este un monitor cu o capacitate de 20 de produse. Lucratorii asteapta cu `wait()` cand rampa este plina, iar curierii asteapta pana cand exista un lot disponibil. Extragerea lotului se face intr-o singura operatie sincronizata, care elibereaza locuri pe rampa si notifica thread-urile aflate in asteptare prin `notifyAll()`. In timpul productiei pleaca loturi de exact 10 produse. Dupa inchiderea productiei se preiau loturile pline ramase, iar eventualul rest de 1-9 produse pleaca intr-o singura cursa. Fiecare `Trip` pastreaza o copie nemodificabila a lotului si ramane in evidenta rampei pana cand curierul apeleaza `finishTrip()`.

Valurile ruleaza in ordinea EXPRESS, STANDARD, ECONOMY. Agentii si coordonatorul folosesc aceeasi bariera de tip `WorkerFailure.Barrier` de doua ori pe val. Prima trecere confirma ca toti agentii si-au scris comenzile din val. Coordonatorul inchide productia, asteapta golirea rampei si terminarea curselor active, apoi deschide valul urmator, daca exista. A doua trecere le permite agentilor sa continue. Agentii fara comenzi in val participa la ambele sincronizari. 

La final, coordonatorul opreste rampa, asteapta terminarea agentilor de comenzi si inchide coada cu `close()`. Lucratorii din depozit se opresc cand `take()` intoarce `null`, adica atunci cand coada este inchisa si goala. Daca apare o eroare in timpul executiei, `WorkerFailure` retine prima cauza, trezeste thread-urile care asteapta la bariere si anuleaza coada si rampa. Fiecare agent care asteapta confirmarea produselor primeste un permis ca sa poata verifica anularea. Coordonatorul asteapta terminarea celor 3 grupuri si propaga eroarea.

## Fisiere, statistici si rapoarte

Fiecare fisier de expediere are propriul `ShipmentWriter`, care sincronizeaza scrierea si apeleaza `flush()` dupa fiecare linie. `ShipmentStatistics` sincronizeaza actualizarea contoarelor de comenzi si produse pe val si adaugarea ID-urilor expediate in lista folosita de raport. Numarul curselor finalizate este actualizat in `finishTrip()`, sub monitorul rampei, iar coordonatorul il preia la inchiderea fiecarui val.

Dupa terminarea celor 3 grupuri, `ShipmentStatistics` foloseste un `ForkJoinPool` pentru a construi, in afara metodei `main`, continutul celor doua fisiere finale. `stats_out.txt` contine cate o linie pentru fiecare val, inclusiv pentru valurile goale. Pentru `raport_out.txt`, clasa `FrequencyTask` extinde `RecursiveTask`, imparte lista de produse expediate in intervale si combina frecventele partiale prin `fork()` si `join()`. Raportul pastreaza cel mult 5 produse, ordonate descrescator dupa numarul de bucati si alfabetic dupa ID la egalitate. Paralelismul si `maximumPoolSize` sunt ambele setate la numarul de workeri ai unui nivel, astfel incat pool-ul nu poate depasi limita `P` de thread-uri.
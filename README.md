**Zadanie 1**

Po uruchomieniu programu wyświelta się wersja Spark oraz PySpark. Można potwierdzić, że sesja Apache spark działa poprawnie.

![](zad1.png)
![](zad1v2.png)
![](zad1v3.png)


**Zadanie 2**

W tym zadaniu przygotowałam źródło danych strumieniowych w pliku CSV. Na dane wejściowe utworzyłam folder "data/input_stream".
Dane wczytałam za pomocą "readStream". Schemat został zdefiniowany za pomocą "StructType".
W ramach zadania wykonałam też podstawowe czyszczenie danych oraz sprawdzenie, czy dataframe jest strumieniowy.

![](zad2.png)

**Zadanie 3**

W tym zadaniu wykonałam dwie transformacje: najpierw filtrowanie zdarzeń tak, żeby uwzględnić tylko rekordy ze statusem "paid",
a następnie dodanie nowej kolumny, która określa wartość zamówienia "normal" albo "high".
Dalej wykonałam agregację wegług kategorii. Wynik agregacji został zapisany w trybie "complete", ponieważ przy agregacji
strumieniowej chcemy widzieć aktualny wynik po każdym przetworzonym batchu.
Podczas działanaia aplikacji dodawałam kolejne pliki CSV, które zostały automatycznie wykryte i przetworzone.

![](zad3v1.png)
![](zad3v2.png)

**Zadanie 4**

Tutaj program został rozbudowany o agregację w oknach czasowych. Zastosowałam okna 10 minutowe na podstawie "event_time"
Dane były grupowane według okna czasowego oraz kategorii.
Zastosowałam też watermarking dla kolumny "event_time" z tolerancją 10 minut, dzięki temu możemy obsługiwać dane które
przychidzą później ale mają wcześniejszy czas zdarzenia.
Następnie sprawdziłam działanie dla danych przychodzących w poprawnej kolejności, danych opóźnionych oaz różnych kategorii i wartości liczbowych.
Wszytskie testy przebiegły pomyślnie.

![](zad4v1.png)
![](zad4v2.png)
![](zad4v3.png)

**Czym różni się czas zdarzenia od czasu przetwarzania?**

Czas zdarzenia to moment, w którym dane zdarzenie faktycznie wystapiło. W tym labie jest to wartość z kolumny "event_time".
Czas przetwarzania to moment, kiedy spark odczytał i przetworzyl dany rekord. Te czasy mogą się różnić, ponieważ plik 
może zostać dodany później niż wynika to z czasu zdarzenia.

**Jaki wpływ ma watermarking na dane opóźnione?**

Watermarking określa jak długo spark ma czekać na dane opóźnione.
Dzięki temu można "doliczyć" rekordy, które pojawiły się później.
Dane, które przekroczą ustawiony watermark, mogą zostać pominięte w aktualizacji wyników bo spark uzna okno za zamknięte.

**Zadanie 5**

Wynik przetwarzania zapisałam do plików w formacie Parquet w folderze "data/output_stream". Checkpoint został skonfigurowany
w folderze "checkpoints/lab11" żeby spark mógł zapamiętywać stan przetworzenia strumienia.
Po uruchomieniu dodałam plik z danymi, spark przetworzył dane i utworzył pliki w folderze "output_stream"
Po ponownym uruchomieniu Spark nie przetworzył ponownie tego samego pliku wejściowego. Liczba plików wynikowych 
pozostała taka sama, co potwierdza poprawne działanie checkpointingu.
Następnie wczytałam zapisane wyniki jako dataframe batch. Dane zawierały wyniki agregacji z podziałemna kategorie 
oraz obliczoną liczbą zdarzeń i suma wartości.


![](zad5v1.png)
![](zad5v2.png)


**Różnica między batch a streaming**

Przetwarzanie batch polega na jednorazowym odczytaniu istniejących danych(dostepnych w momencie uruchomienia) i 
wykonaniu na nich obliczeń.
Przetwarzanie streaming działa w sposób ciągły. Program śledzi folder wejściowy i przetwarza nowe dane,
które pojawiają się w czasie działania programu.


**Tryby append, update i complete**

Append dopisuje tylko nowe wyniki, które są już gotowe do zapisania. W przypadku okien czasowych i watermarkingu 
wynik jest zapisany wtedy, kiedy spark uzna dane okno za zamknięte.
Tryb update aktualizuje tylko wiersze, które zmieniły się od poprzedniego batcha.
Complete natomiast wypisuje za każdym razem całą aktualną tabelę wynikową.


**Checkpointing a zwykły zapis plików wynikowych**

Zwykły zapis zapisuje dane końcowe do wskazanego folderu a checkpointing zapisuje informacje potrzebne do tego aby
kontunuować pracę po restarcie. Dzięki temu spark wie, które dane zostały już przetworzone i nie robi tego ponownie 
po restarcie aplikacji.





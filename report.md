# Ring of the Middle Earth - Proje Raporu

## 1. Servislerin Dağıtık Çalıştırılmasının Anlatımı ve Gösterimi
Projemiz, Akka Cluster (Option A) mimarisi kullanılarak dağıtık bir yapıda tasarlanmıştır. `docker-compose.yml` dosyası üzerinden servisler başlatılır. Sistemde 3 adet Akka Node'u (akka-node-1, akka-node-2, akka-node-3) bulunur. Ayrıca event sourcing ve message broker işlemleri için Kafka, Zookeeper ve Schema Registry servisleri de ayağa kalkar.
Dağıtık yapı, Akka'nın **Cluster Sharding** özelliği ile sağlanır. Unit, Region ve Path aktörleri bu 3 node üzerine dağıtılarak yük dengelenir ve hata toleransı (fault tolerance) sağlanır. Herhangi bir node çöktüğünde (örneğin `docker stop akka-node-2`), Akka Cluster otomatik olarak o node üzerindeki shard'ları diğer aktif node'lara taşır ve sistem duraksamadan çalışmaya devam eder.

## 2. Proje Kodunun Çalıştırılması ve İşletimi (Karşılıklı Senaryo)
Proje kodunu başlatmak için proje dizininde `make up` komutu çalıştırılır. Bu işlem Docker container'larını derleyip ayağa kaldırır. Sonrasında `ui/index.html` dosyası iki farklı tarayıcı penceresinde açılır.
- **Tarayıcı 1:** "Light Side (Free Peoples)" seçilip oyuna başlanır.
- **Tarayıcı 2:** "Dark Side (The Shadow)" seçilip oyuna başlanır.

Karşılıklı senaryo işletiminde, Light Side oyuncusu Ring Bearer'a (Frodo) hedef rotayı (`ASSIGN_ROUTE`) verir. Aynı anda Dark Side oyuncusu, Nazgul'leri yollara konuşlandırır (`BLOCK_PATH`, `SEARCH_PATH`). Akka backend'i, Kafka üzerinden gelen bu raw order'ları işler, geçerliliğini denetler ve her tur (turn) sonunda sonuçları `game.broadcast` topiği üzerinden yayınlar. UI (game.js), SSE (Server-Sent Events) bağlantısıyla bu güncellemeleri dinler ve harita üzerinde eşzamanlı olarak gösterir.

## 3. Kodun Önemli Bölümlerinin Açıklanması
- **Information Hiding (Bilgi Gizleme):** Oyunun en kritik kurallarından biri Ring Bearer'ın konumunun Dark Side'dan gizlenmesidir. Bu kural `RingBearerActor` (Cluster Singleton) içerisinde konumun dışarıya sızdırılmamasıyla ve `WorldStateActor` turn sonuçlarını yayınlarken Ring Bearer verisinin Dark Side SSE yayınlarından filtrelenmesiyle (stripRingBearer mantığı) sağlanmıştır. Dark Side tarayıcısında RingBearerRegion her zaman `""` olarak döner.
- **Cluster Sharding:** `UnitActor`, `RegionActor` ve `PathActor` dinamik olarak cluster üzerinde dağıtılır. Config'ten okunan verilerle çalışırlar; kod içerisinde asla "witch-king" gibi hardcoded string karşılaştırmaları yer almaz. Davranışlar `config.indestructible`, `config.maia` gibi özelliklere bağlıdır.
- **Maia Dispatch:** Gandalf ve Saruman ikisi de `MAIA_ABILITY` order'ı alırlar ancak `UnitConfig` içindeki parametrelerine (ve bulundukları path'e) göre farklı mantıklar işletilir. Biri geçici olarak yolu açarken (TEMPORARILY_OPEN), diğeri yolu kalıcı olarak yozlaştırır (surveillanceLevel=3).
- **Analiz Endpoint'leri:** `GET /analysis/routes` ve `GET /analysis/intercept` istekleri, global bir singleton'ı meşgul etmek yerine asenkron `Future.sequence` yapısı kullanılarak anlık (on-demand) concurrent scatter-gather mantığı ile shard'lara sorulur ve risk hesaplaması yapılır.

## 4. Test Senaryolarının İşletimi
Projede kodun tüm kural ve gereksinimleri karşıladığından emin olmak için Scala Test framework'ü ile unit testler yazılmıştır (`option-a/src/test/scala/rotr/`). 
Testleri çalıştırmak için projede `make test` (veya `cd option-a && sbt test`) komutu girilir. Docker ya da Kafka'ya ihtiyaç duymadan çalışırlar. 
İşletilen test senaryoları (Toplam 29 Test):
- **UnitActorSpec (10 senaryo):** Hasar alma, respawn olma, hareket etme ve indestructible durumları.
- **PathActorSpec (7 senaryo):** Yol bloklama, tehdit oluşturma ve Gandalf/Saruman maia yetenekleri ile kalıcı/geçici yol değişimleri.
- **CombatSpec (8 senaryo):** Kale avantajları, liderlik (leadership) bonusları ve Uruk-Hai'nin kale avantajını yok sayma mekanikleri hesaplaması.
- **RingBearerActorSpec (4 senaryo):** Sauron'un Mordor'da aktif olması durumunda Nazgul menzil artışı (range+1) ve tespit edilme (exposed=true) koşulları.

## 5. Raporun Açıklanması
Bu proje, istenilen "Dağıtık Uygulama Geliştirme" gereksinimlerini (Event Sourcing, Cluster Sharding, Actor Model, SSE Stream) modern asenkron programlama yöntemleriyle başarılı bir şekilde yerine getirmektedir. Mimari, hem performans hem de güvenlik (bilgi asimetrisi) kurallarına bütünüyle sadık kalmış ve istenen tüm edge-case testlerini başarıyla geçmiştir. UI tarafı ise Vanilla JS ile dinamik SVG harita render edebilecek ve analiz datalarını interaktif olarak sunacak formda geliştirilmiştir.

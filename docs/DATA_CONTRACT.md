# Data Contract: US Candy Distributor

## Sumber Data

- Nama Sumber: Maven Analytics — US Candy Distributor
- Pemilik Data: Maven Analytics (Public Domain)
- Frekuensi Update: Statis (dataset historis)

## Tabel Sumber

### Candy_Factories.csv
- Factory (String): nama pabrik (PK)
- Latitude (Float): koordinat lintang
- Longitude (Float): koordinat bujur

### Candy_Products.csv
- Division (String): divisi produk (Chocolate, Sugar, Other)
- Product Name (String): nama produk
- Factory (String): pabrik (FK ke Factories)
- Product ID (String): kode unik produk (PK)
- Unit Price (Float): harga jual per unit
- Unit Cost (Float): biaya produksi per unit

### Candy_Sales.csv
- Row ID (Integer): nomor baris
- Order ID (String): ID unik order
- Order Date (Date): tanggal order
- Ship Date (Date): tanggal pengiriman
- Ship Mode (String): metode pengiriman
- Customer ID (Integer): ID pelanggan
- Country/Region (String): negara/wilayah
- City (String): kota pelanggan
- State/Province (String): provinsi pelanggan
- Postal Code (String): kode pos pelanggan (FK ke uszips)
- Division (String): divisi produk
- Region (String): wilayah penjualan
- Product ID (String): kode produk (FK ke Products)
- Product Name (String): nama produk
- Sales (Float): total nilai penjualan
- Units (Integer): jumlah unit terjual
- Gross Profit (Float): laba kotor
- Cost (Float): biaya total

### Candy_Targets.csv
- Division (String): nama divisi (PK)
- Target (Integer): target penjualan tahunan per divisi

### uszips.csv
- zip (Integer): kode pos (PK)
- lat (Float): koordinat lintang
- lng (Float): koordinat bujur
- city (String): nama kota
- state_id (String): kode negara bagian (2 huruf)
- state_name (String): nama negara bagian
- population (Float): jumlah penduduk

## Aturan Validasi (Quality Gate)

- Sales >= 0
- Units > 0
- Product ID tidak null
- Order Date tidak null
- Division in Chocolate, Sugar, Other

Data yang gagal validasi dipindahkan ke candy-silver/quarantine_sales/.

## Aturan Deduplikasi

- Candy_Sales: primary key Row ID
- Candy_Products: primary key Product ID
- Candy_Factories: primary key Factory
- Candy_Targets: primary key Division
- uszips: primary key zip
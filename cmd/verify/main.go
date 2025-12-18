package main

import (
	"database/sql"
	"encoding/csv"
	"fmt"
	"os"

	_ "github.com/marcboeker/go-duckdb"
)

func main() {
	fmt.Println("═══════════════════════════════════════════════════════════")
	fmt.Println("           PIPELINE METRICS VERIFICATION")
	fmt.Println("═══════════════════════════════════════════════════════════")

	csvPath := "./data/data.csv"
	dbPath := "./data/warehouse.duckdb"

	csvRows := countCSVRows(csvPath)
	fmt.Printf("\n📄 SOURCE: CSV File (%s)\n", csvPath)
	fmt.Printf("   Total rows (excluding header): %d\n", csvRows)

	db, err := sql.Open("duckdb", dbPath)
	if err != nil {
		fmt.Printf("Failed to open database: %v\n", err)
		os.Exit(1)
	}
	defer db.Close()

	var dbCount int
	db.QueryRow("SELECT COUNT(*) FROM raw_data.raw_orders").Scan(&dbCount)
	fmt.Printf("\n💾 DESTINATION: DuckDB (%s)\n", dbPath)
	fmt.Printf("   Total rows loaded: %d\n", dbCount)

	fmt.Println("\n───────────────────────────────────────────────────────────")
	fmt.Println("📊 DATA QUALITY CHECKS")
	fmt.Println("───────────────────────────────────────────────────────────")

	var nullInvoice int
	db.QueryRow("SELECT COUNT(*) FROM raw_data.raw_orders WHERE invoice_no IS NULL OR invoice_no = ''").Scan(&nullInvoice)
	fmt.Printf("   Null/Empty InvoiceNo:     %d %s\n", nullInvoice, checkMark(nullInvoice == 0))

	var nullStockCode int
	db.QueryRow("SELECT COUNT(*) FROM raw_data.raw_orders WHERE stock_code IS NULL OR stock_code = ''").Scan(&nullStockCode)
	fmt.Printf("   Null/Empty StockCode:     %d %s\n", nullStockCode, checkMark(nullStockCode == 0))

	var negativeQty int
	db.QueryRow("SELECT COUNT(*) FROM raw_data.raw_orders WHERE quantity <= 0").Scan(&negativeQty)
	fmt.Printf("   Negative/Zero Quantity:   %d %s\n", negativeQty, checkMark(negativeQty == 0))

	var negativePrice int
	db.QueryRow("SELECT COUNT(*) FROM raw_data.raw_orders WHERE unit_price < 0").Scan(&negativePrice)
	fmt.Printf("   Negative UnitPrice:       %d %s\n", negativePrice, checkMark(negativePrice == 0))

	var nullDate int
	db.QueryRow("SELECT COUNT(*) FROM raw_data.raw_orders WHERE invoice_date IS NULL").Scan(&nullDate)
	fmt.Printf("   Null InvoiceDate:         %d %s\n", nullDate, checkMark(nullDate == 0))

	fmt.Println("\n───────────────────────────────────────────────────────────")
	fmt.Println("📈 DATA STATISTICS")
	fmt.Println("───────────────────────────────────────────────────────────")

	var uniqueInvoices int
	db.QueryRow("SELECT COUNT(DISTINCT invoice_no) FROM raw_data.raw_orders").Scan(&uniqueInvoices)
	fmt.Printf("   Unique Invoices:          %d\n", uniqueInvoices)

	var uniqueProducts int
	db.QueryRow("SELECT COUNT(DISTINCT stock_code) FROM raw_data.raw_orders").Scan(&uniqueProducts)
	fmt.Printf("   Unique Products:          %d\n", uniqueProducts)

	var uniqueCustomers int
	db.QueryRow("SELECT COUNT(DISTINCT customer_id) FROM raw_data.raw_orders WHERE customer_id != ''").Scan(&uniqueCustomers)
	fmt.Printf("   Unique Customers:         %d\n", uniqueCustomers)

	var uniqueCountries int
	db.QueryRow("SELECT COUNT(DISTINCT country) FROM raw_data.raw_orders").Scan(&uniqueCountries)
	fmt.Printf("   Unique Countries:         %d\n", uniqueCountries)

	var minDate, maxDate string
	db.QueryRow("SELECT MIN(invoice_date), MAX(invoice_date) FROM raw_data.raw_orders").Scan(&minDate, &maxDate)
	fmt.Printf("   Date Range:               %s to %s\n", minDate[:10], maxDate[:10])

	var totalRevenue float64
	db.QueryRow("SELECT SUM(quantity * unit_price) FROM raw_data.raw_orders").Scan(&totalRevenue)
	fmt.Printf("   Total Revenue:            £%.2f\n", totalRevenue)

	fmt.Println("\n───────────────────────────────────────────────────────────")
	fmt.Println("🔍 RECONCILIATION")
	fmt.Println("───────────────────────────────────────────────────────────")

	rejected := csvRows - dbCount
	fmt.Printf("   CSV Rows:                 %d\n", csvRows)
	fmt.Printf("   Loaded Rows:              %d\n", dbCount)
	fmt.Printf("   Rejected Rows:            %d (%.2f%%)\n", rejected, float64(rejected)/float64(csvRows)*100)

	fmt.Println("\n═══════════════════════════════════════════════════════════")
	if nullInvoice == 0 && nullStockCode == 0 && negativeQty == 0 && negativePrice == 0 {
		fmt.Println("✅ ALL QUALITY CHECKS PASSED!")
	} else {
		fmt.Println("⚠️  SOME QUALITY CHECKS FAILED - Review above")
	}
	fmt.Println("═══════════════════════════════════════════════════════════")
}

func countCSVRows(path string) int {
	file, err := os.Open(path)
	if err != nil {
		return 0
	}
	defer file.Close()

	reader := csv.NewReader(file)
	records, err := reader.ReadAll()
	if err != nil {
		return 0
	}

	return len(records) - 1
}

func checkMark(ok bool) string {
	if ok {
		return "✅"
	}
	return "❌"
}

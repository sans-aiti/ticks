package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/joho/godotenv"
	"github.com/shopspring/decimal"
	"github.com/ulikunitz/xz/lzma"
)

type Tick struct {
	Timestamp  time.Time
	Instrument string
	Ask        decimal.Decimal
	Bid        decimal.Decimal
	AskVolume  uint32
	BidVolume  uint32
	Version    time.Time
}

const (
	ColorReset  = "\033[0m"
	ColorRed    = "\033[31m"
	ColorGreen  = "\033[32m"
	ColorYellow = "\033[33m"
	ColorBlue   = "\033[34m"
	ColorGray   = "\033[90m"
)

var db *sql.DB

func main() {
	totalStart := time.Now()

	log.SetFlags(log.Ldate | log.Ltime | log.Lmicroseconds)

	if err := godotenv.Load(); err != nil {
		log.Printf(ColorYellow + "[WARN] .env file not found; using OS environment" + ColorReset)
	}

	conn, err := connectDB()
	if err != nil {
		log.Fatalf(ColorRed+"[FATAL] Failed to connect to ClickHouse: %v"+ColorReset, err)
	}
	db = conn
	defer func() {
		if err := db.Close(); err != nil {
			log.Printf(ColorRed+"[ERROR] Failed to close database connection: %v"+ColorReset, err)
		}
	}()

	startDateStr := os.Getenv("START_DATE")
	endDateStr := os.Getenv("END_DATE")

	if startDateStr == "" || endDateStr == "" {
		log.Fatal(ColorRed + "[FATAL] START_DATE and END_DATE must be set" + ColorReset)
	}

	layout := "2006-01-02"
	startDate, err := time.Parse(layout, startDateStr)
	if err != nil {
		log.Fatalf(ColorRed+"[FATAL] Invalid START_DATE: %v"+ColorReset, err)
	}
	endDate, err := time.Parse(layout, endDateStr)
	if err != nil {
		log.Fatalf(ColorRed+"[FATAL] Invalid END_DATE: %v"+ColorReset, err)
	}

	instrumentPrecisions := map[string]int32{
		"XAUUSD": 3, "AUDJPY": 3, "CHFJPY": 3, "CADJPY": 3, "GBPJPY": 3, "EURJPY": 3,
		"NZDJPY": 3, "USDJPY": 3, "GBPUSD": 5, "EURUSD": 5, "USDCHF": 5, "USDCAD": 5,
		"AUDUSD": 5, "NZDUSD": 5, "EURGBP": 5, "EURNZD": 5,
	}

	inputBaseDir := "resources/bi5"

	log.Printf(ColorGreen+"[INFO] Starting conversion for %d instruments (%s to %s)"+ColorReset, len(instrumentPrecisions), startDateStr, endDateStr)

	logChan := make(chan string, 100)
	var logWg sync.WaitGroup
	logWg.Add(1)

	go func() {
		defer logWg.Done()
		for msg := range logChan {
			log.Print(msg)
		}
	}()

	for d := startDate; !d.After(endDate); d = d.AddDate(0, 0, 1) {
		dayStart := time.Now()
		log.Printf(ColorBlue+"[INFO] Processing date: %s"+ColorReset, d.Format("2006-01-02"))

		var wg sync.WaitGroup

		for instrument, precision := range instrumentPrecisions {
			wg.Add(1)

			go func(currentDay time.Time, inst string, prec int32) {
				defer wg.Done()

				pipValue := decimal.New(1, prec)
				for h := 0; h < 24; h++ {
					currentTime := time.Date(currentDay.Year(), currentDay.Month(), currentDay.Day(), h, 0, 0, 0, time.UTC)
					processHourFromFile(currentTime, inst, inputBaseDir, pipValue, logChan)
				}
			}(d, instrument, precision)
		}

		wg.Wait()

		duration := time.Since(dayStart)
		log.Printf(ColorGreen+"[INFO] Finished processing date %s in %s"+ColorReset, d.Format("2006-01-02"), duration)
	}

	close(logChan)
	logWg.Wait()

	totalDuration := time.Since(totalStart)
	log.Printf(ColorGreen+"[INFO] Total conversion finished in %s"+ColorReset, totalDuration)
	log.Println(ColorGreen + "[INFO] All conversions finished successfully." + ColorReset)
}

func connectDB() (*sql.DB, error) {
	host := os.Getenv("CLICKHOUSE_HOST")
	port := os.Getenv("CLICKHOUSE_PORT")
	dbName := os.Getenv("CLICKHOUSE_DB")
	user := os.Getenv("CLICKHOUSE_USER")
	password := os.Getenv("CLICKHOUSE_PASSWORD")

	addr := fmt.Sprintf("%s:%s", host, port)

	conn := clickhouse.OpenDB(&clickhouse.Options{
		Addr: []string{addr},
		Auth: clickhouse.Auth{
			Database: dbName,
			Username: user,
			Password: password,
		},
		ClientInfo: clickhouse.ClientInfo{Products: []struct{ Name, Version string }{{Name: "ticks-converter", Version: "1.0.0"}}},
	})

	if err := conn.Ping(); err != nil {
		return nil, err
	}
	log.Println(ColorGreen + "[INFO] Successfully connected to ClickHouse" + ColorReset)
	return conn, nil
}

func isHourCompleted(instrument string, hourTimestamp time.Time) (bool, error) {
	var count int
	query := "SELECT count() FROM geonera.ticks_status WHERE instrument = ? AND hour_timestamp = ? AND status = 'completed'"
	err := db.QueryRow(query, instrument, hourTimestamp).Scan(&count)
	if err != nil {
		return false, err
	}
	return count > 0, nil
}

func processHourFromFile(t time.Time, instrument, inputBaseDir string, pipValue decimal.Decimal, logChan chan<- string) {
	year := t.Year()
	month := int(t.Month())
	day := t.Day()
	hour := t.Hour()
	fileName := fmt.Sprintf("%s-%d-%02d-%02d-%02d.bi5", instrument, year, month, day, hour)

	completed, err := isHourCompleted(instrument, t)
	if err != nil {
		logChan <- fmt.Sprintf(ColorRed+"[ERROR] Failed to check status for %s: %v"+ColorReset, fileName, err)
		return
	}
	if completed {
		logChan <- fmt.Sprintf(ColorGray+"[SKIP] Already processed: %s"+ColorReset, fileName)
		return
	}

	filePath := filepath.Join(inputBaseDir, instrument, fmt.Sprintf("%d", year), fileName)

	fileData, err := os.ReadFile(filePath)
	if err != nil {
		if !os.IsNotExist(err) {
			logChan <- fmt.Sprintf(ColorRed+"[ERROR] Failed to read %s: %v"+ColorReset, fileName, err)
		}
		return
	}

	if len(fileData) == 0 {
		if err := updateStatus(instrument, t, fileName, 0); err != nil {
			logChan <- fmt.Sprintf(ColorRed+"[ERROR] Failed to update status for empty file %s: %v"+ColorReset, fileName, err)
		} else {
			logChan <- fmt.Sprintf(ColorYellow+"[WARN] Skipping empty file: %s"+ColorReset, fileName)
		}
		return
	}

	lzmaReader, err := lzma.NewReader(bytes.NewReader(fileData))
	if err != nil {
		logChan <- fmt.Sprintf(ColorRed+"[ERROR] Decompression failed for %s: %v"+ColorReset, fileName, err)
		return
	}

	decompressedData, err := io.ReadAll(lzmaReader)
	if err != nil {
		logChan <- fmt.Sprintf(ColorRed+"[ERROR] Failed reading decompressed data from %s: %v"+ColorReset, fileName, err)
		return
	}

	ticks, err := parseTicks(decompressedData, t, instrument, pipValue)
	if err != nil {
		logChan <- fmt.Sprintf(ColorRed+"[ERROR] Failed to parse ticks for %s: %v"+ColorReset, fileName, err)
		return
	}

	if len(ticks) > 0 {
		if err := saveToClickHouse(ticks); err != nil {
			logChan <- fmt.Sprintf(ColorRed+"[ERROR] Failed to save ticks to DB for %s: %v"+ColorReset, fileName, err)
		} else {
			if err := updateStatus(instrument, t, fileName, len(ticks)); err != nil {
				logChan <- fmt.Sprintf(ColorRed+"[ERROR] Failed to update status for %s: %v"+ColorReset, fileName, err)
			} else {
				logChan <- fmt.Sprintf(ColorGreen+"[OK] Success: %s (%d ticks)"+ColorReset, fileName, len(ticks))
			}
		}
	} else {
		if err := updateStatus(instrument, t, fileName, 0); err != nil {
			logChan <- fmt.Sprintf(ColorRed+"[ERROR] Failed to update status for file with no ticks %s: %v"+ColorReset, fileName, err)
		} else {
			logChan <- fmt.Sprintf(ColorYellow+"[WARN] Processed file with no ticks: %s"+ColorReset, fileName)
		}
	}
}

func saveToClickHouse(ticks []Tick) error {
	ctx := context.Background()
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer func() {
		if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
			log.Printf(ColorRed+"[ERROR] Transaction rollback failed: %v"+ColorReset, err)
		}
	}()

	stmt, err := tx.PrepareContext(ctx, "INSERT INTO geonera.ticks (timestamp, instrument, bid, ask, bid_volume, ask_volume, version) VALUES (?, ?, ?, ?, ?, ?, ?)")
	if err != nil {
		return err
	}
	defer func() {
		if err := stmt.Close(); err != nil {
			log.Printf(ColorRed+"[ERROR] Failed to close statement: %v"+ColorReset, err)
		}
	}()

	for _, tick := range ticks {
		_, err := stmt.ExecContext(ctx,
			tick.Timestamp, tick.Instrument, tick.Bid, tick.Ask,
			tick.BidVolume, tick.AskVolume, tick.Version,
		)
		if err != nil {
			return err
		}
	}

	return tx.Commit()
}

func updateStatus(instrument string, hourTimestamp time.Time, fileName string, tickCount int) error {
	ctx := context.Background()
	_, err := db.ExecContext(ctx, `
		INSERT INTO geonera.ticks_status (instrument, hour_timestamp, status, file_name, tick_count, last_updated)
		VALUES (?, ?, ?, ?, ?, ?)`,
		instrument, hourTimestamp, "completed", fileName, tickCount, time.Now().UTC(),
	)
	return err
}

func parseTicks(data []byte, hourStart time.Time, instrument string, pipValue decimal.Decimal) ([]Tick, error) {
	var ticks []Tick
	reader := bytes.NewReader(data)
	tickRecord := make([]byte, 20)
	versionTime := time.Now().UTC()

	for {
		_, err := io.ReadFull(reader, tickRecord)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("error reading tick record: %v", err)
		}

		timeOffset := binary.BigEndian.Uint32(tickRecord[0:4])
		askPriceRaw := binary.BigEndian.Uint32(tickRecord[4:8])
		bidPriceRaw := binary.BigEndian.Uint32(tickRecord[8:12])
		askVolumeRaw := binary.BigEndian.Uint32(tickRecord[12:16])
		bidVolumeRaw := binary.BigEndian.Uint32(tickRecord[16:20])

		tickTimestamp := hourStart.Add(time.Duration(timeOffset) * time.Millisecond)

		askPrice := decimal.NewFromInt32(int32(askPriceRaw)).Div(pipValue)
		bidPrice := decimal.NewFromInt32(int32(bidPriceRaw)).Div(pipValue)

		ticks = append(ticks, Tick{
			Timestamp:  tickTimestamp,
			Instrument: instrument,
			Ask:        askPrice,
			Bid:        bidPrice,
			AskVolume:  askVolumeRaw,
			BidVolume:  bidVolumeRaw,
			Version:    versionTime,
		})
	}
	return ticks, nil
}

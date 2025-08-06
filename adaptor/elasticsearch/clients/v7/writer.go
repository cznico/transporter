package v7

import (
	"context"
	"fmt"
	"sync"
	"time"

	elastic "github.com/olivere/elastic/v7"

	"github.com/compose/transporter/adaptor/elasticsearch/clients"
    "github.com/compose/transporter/client"
    "github.com/compose/transporter/log"
    "github.com/compose/transporter/message"
    "github.com/compose/transporter/message/ops"
    version "github.com/hashicorp/go-version"
)

var (
	_ client.Writer = &Writer{}
	_ client.Closer = &Writer{}
)

// Writer implements client.Writer and client.Session for sending requests to an elasticsearch
// cluster via its _bulk API.
type Writer struct {
	index string
	bp    *elastic.BulkProcessor
	sync.Mutex
	confirmChan chan struct{}
	logger      log.Logger
	writeErr    error
	parentID    string
}

func init() {
	constraint, _ := version.NewConstraint(">= 7.0")
	clients.Add("v7", constraint, func(opts *clients.ClientOptions) (client.Writer, error) {
		esOptions := []elastic.ClientOptionFunc{
			elastic.SetURL(opts.URLs...),
			elastic.SetSniff(false),
			elastic.SetHttpClient(opts.HTTPClient),
			elastic.SetMaxRetries(2),
		}
		if opts.UserInfo != nil {
			if pwd, ok := opts.UserInfo.Password(); ok {
				esOptions = append(esOptions, elastic.SetBasicAuth(opts.UserInfo.Username(), pwd))
			}
		}
		esClient, err := elastic.NewClient(esOptions...)
		if err != nil {
			return nil, err
		}
		w := &Writer{
			index:    opts.Index,
			parentID: opts.ParentID,
			logger:   log.With("writer", "elasticsearch").With("version", 7),
		}
		p, err := esClient.BulkProcessor().
			Name("TransporterWorker-1").
			Workers(2).
			BulkActions(1000).              // commit if # requests >= 1000
			BulkSize(2 << 20).              // commit if size of requests >= 2 MB
			FlushInterval(5 * time.Second). // commit every 5s
			Before(w.preBulkProcessor).
			After(w.postBulkProcessor).
			Do(context.Background())
		if err != nil {
			return nil, err
		}
		w.bp = p
		return w, nil
	})
}

func (w *Writer) Write(msg message.Msg) func(client.Session) (message.Msg, error) {
	return func(s client.Session) (message.Msg, error) {
		if w.writeErr != nil {
			return msg, w.writeErr
		}
		w.Lock()
		w.confirmChan = msg.Confirms()
		w.Unlock()
		var id string
		if _, ok := msg.Data()["_id"]; ok {
			id = msg.ID()
			msg.Data().Delete("_id")
		}
		var pID string
		if _, ok := msg.Data()[w.parentID]; ok {
			pID = msg.Data()[w.parentID].(string)
			msg.Data().Delete(w.parentID)
		}

		var esIndex string
        if _, ok := msg.Data()["_esIndex"]; ok {
            esIndex = msg.Data()["_esIndex"].(string)
        } else {
            esIndex = w.index
        }

		var br elastic.BulkableRequest
		switch msg.OP() {
		case ops.Delete:
			// we need to flush any pending writes here or this could fail because we're using
			// more than 1 worker
			w.bp.Flush()
			indexReq := elastic.NewBulkDeleteRequest().Index(esIndex).Id(id)
			if pID != "" {
				indexReq.Routing(pID)
			}
			br = indexReq
		case ops.Insert:
			indexReq := elastic.NewBulkIndexRequest().Index(esIndex).Id(id)
			if pID != "" {
				indexReq.Parent(pID)
				indexReq.Routing(pID)
			}
			indexReq.Doc(msg.Data())
			br = indexReq
		case ops.Update:
			indexReq := elastic.NewBulkUpdateRequest().Index(esIndex).Id(id)
			if pID != "" {
				indexReq.Parent(pID)
				indexReq.Routing(pID)
			}
			indexReq.Doc(msg.Data())
			br = indexReq
		}

		w.bp.Add(br)
		return msg, nil
	}
}

// Close is called by clients.Close() when it receives on the done channel.
func (w *Writer) Close() {
	w.logger.Infoln("closing BulkProcessor")
	w.bp.Close()
}

func (w *Writer) preBulkProcessor(executionID int64, requests []elastic.BulkableRequest) {
	// we need to lock the Writer to ensure the confirmChan is not changed until postBulkProcessor has been called
	w.Lock()
	
	// Log information about the bulk request
	totalSize := 0
	opCounts := make(map[string]int)
	
	for _, req := range requests {
		// Get request type
		reqType := "unknown"
		switch req.(type) {
		case *elastic.BulkIndexRequest:
			reqType = "index"
		case *elastic.BulkUpdateRequest:
			reqType = "update"
		case *elastic.BulkDeleteRequest:
			reqType = "delete"
		}
		opCounts[reqType]++
		
		// Estimate size
		reqJson, _ := req.Source()
		totalSize += len(fmt.Sprintf("%v", reqJson))
	}
	
	w.logger.With("executionID", executionID).
		With("request_count", len(requests)).
		With("estimated_size_bytes", totalSize).
		With("operations", fmt.Sprintf("%v", opCounts)).
		Infof("starting bulk operation with %d requests (%d bytes)", len(requests), totalSize)
}

func (w *Writer) postBulkProcessor(executionID int64, reqs []elastic.BulkableRequest, resp *elastic.BulkResponse, err error) {
	defer w.Unlock()
	if resp != nil && err == nil {
		w.logger.With("executionID", executionID).
			With("took", fmt.Sprintf("%dms", resp.Took)).
			With("succeeded", len(resp.Succeeded())).
			With("failed", len(resp.Failed())).
			With("request_count", len(reqs)).
			Infof("_bulk flush completed: %d succeeded, %d failed, took %dms",
				len(resp.Succeeded()), len(resp.Failed()), resp.Took)

		// Log slow bulk operations
		if resp.Took > 10000 { // 10 seconds
			w.logger.With("executionID", executionID).
				With("took_ms", resp.Took).
				With("request_count", len(reqs)).
				Infof("WARN: slow bulk operation detected (%dms)", resp.Took)
		}

		if len(resp.Failed()) > 0 {
			// Group failures by error type for better analysis
			errorCounts := make(map[string]int)
			
			for i, f := range resp.Failed() {
				errorType := "unknown"
				if f.Error != nil {
					errorType = f.Error.Type
				}
				errorCounts[errorType]++
				
				w.logger.With("executionID", executionID).
					With("index", f.Index).
					With("type", f.Type).
					With("id", f.Id).
					With("error", fmt.Sprintf("%#v", f.Error)).
					Errorln(fmt.Sprintf("_bulk failed list [%d]", i))
			}
			
			w.logger.With("executionID", executionID).
				With("error_counts", fmt.Sprintf("%v", errorCounts)).
				Errorf("bulk operation had %d failures", len(resp.Failed()))
		}

		if w.confirmChan != nil && len(resp.Failed()) == 0 {
			w.confirmChan <- struct{}{}
		}
	}
	if err != nil {
		w.logger.With("executionID", executionID).
			With("request_count", len(reqs)).
			Errorf("bulk operation error: %s", err)
	}
	w.writeErr = err
}
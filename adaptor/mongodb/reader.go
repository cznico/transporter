package mongodb

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/compose/transporter/client"
	"github.com/compose/transporter/commitlog"
	"github.com/compose/transporter/log"
	"github.com/compose/transporter/message"
	"github.com/compose/transporter/message/data"
	"github.com/compose/transporter/message/ops"
	mgo "gopkg.in/mgo.v2"
	"gopkg.in/mgo.v2/bson"
)

var (
	_ client.Reader = &Reader{}

	// DefaultCollectionFilter is an empty map of empty maps
	DefaultCollectionFilter = map[string]CollectionFilter{}
)

// CollectionFilter is just a typed map of strings of map[string]interface{}
type CollectionFilter map[string]interface{}

// Reader implements the behavior defined by client.Reader for interfacing with MongoDB.
type Reader struct {
	tail              bool
	collectionFilters map[string]CollectionFilter
	oplogTimeout      time.Duration
}

func newReader(tail bool, filters map[string]CollectionFilter) client.Reader {
	return &Reader{tail, filters, 5 * time.Second}
}

func (r *Reader) Read(resumeMap map[string]client.MessageSet, filterFn client.NsFilterFunc) client.MessageChanFunc {
	return func(s client.Session, done chan struct{}) (chan client.MessageSet, error) {
		out := make(chan client.MessageSet)
		session := s.(*Session).mgoSession.Copy()
		go func() {
			defer func() {
				session.Close()
				close(out)
			}()
			log.With("db", session.DB("").Name).Infoln("starting Read func")
			collections, err := r.listCollections(session.Copy(), filterFn)
			if err != nil {
				log.With("db", session.DB("").Name).Errorf("unable to list collections, %s", err)
				return
			}
			var wg sync.WaitGroup
			for _, c := range collections {
				var lastID interface{}
				oplogTime := timeAsMongoTimestamp(time.Now())
				var mode commitlog.Mode // default to Copy
				if m, ok := resumeMap[c]; ok {
					lastID = m.Msg.Data().Get("_id")
					mode = m.Mode
					oplogTime = timeAsMongoTimestamp(time.Unix(m.Timestamp, 0))
				}
				if mode == commitlog.Copy {
					if err := r.iterateCollection(r.iterate(lastID, session.Copy(), c), out, done, int64(oplogTime)>>32); err != nil {
						log.With("db", session.DB("").Name).Errorln(err)
						return
					}
					log.With("db", session.DB("").Name).With("collection", c).Infoln("iterating complete")
				}
				if r.tail {
					wg.Add(1)
					log.With("collection", c).Infof("oplog start timestamp: %d", oplogTime)
					go func(wg *sync.WaitGroup, c string, o bson.MongoTimestamp) {
						defer wg.Done()
						errc := r.tailCollection(c, session.Copy(), o, out, done)
						for err := range errc {
							log.With("db", session.DB("").Name).With("collection", c).Errorln(err)
							return
						}
					}(&wg, c, oplogTime)
				}
			}
			log.With("db", session.DB("").Name).Infoln("Read completed")
			// this will block if we're tailing
			wg.Wait()
		}()

		return out, nil
	}
}

func (r *Reader) listCollections(mgoSession *mgo.Session, filterFn func(name string) bool) ([]string, error) {
	defer mgoSession.Close()
	var colls []string
	db := mgoSession.DB("")
	collections, err := db.CollectionNames()
	if err != nil {
		return colls, err
	}
	log.With("db", db.Name).With("num_collections", len(collections)).Infoln("collection count")
	for _, c := range collections {
		if filterFn(c) && !strings.HasPrefix(c, "system.") {
			log.With("db", db.Name).With("collection", c).Infoln("adding for iteration...")
			colls = append(colls, c)
		} else {
			log.With("db", db.Name).With("collection", c).Infoln("skipping iteration...")
		}
	}
	log.With("db", db.Name).Infoln("done iterating collections")
	return colls, nil
}

func (r *Reader) iterateCollection(in <-chan message.Msg, out chan<- client.MessageSet, done chan struct{}, origOplogTime int64) error {
	for {
		select {
		case msg, ok := <-in:
			if !ok {
				return nil
			}
			out <- client.MessageSet{
				Msg:       msg,
				Timestamp: origOplogTime,
			}
		case <-done:
			return errors.New("iteration cancelled")
		}
	}
}

func (r *Reader) iterate(lastID interface{}, s *mgo.Session, c string) <-chan message.Msg {
	msgChan := make(chan message.Msg)
	go func() {
		defer func() {
			s.Close()
			close(msgChan)
		}()
		db := s.DB("").Name
		canReissueQuery := r.requeryable(c, s)
		for {
			startTime := time.Now()
			log.With("collection", c).Infoln("iterating...")
			session := s.Copy()
			iter := r.catQuery(c, lastID, session).Iter()
			var result bson.M
			docCount := 0
			largeDocCount := 0
			maxDocSize := 0
			
			for iter.Next(&result) {
				docCount++
				docSize := len(fmt.Sprintf("%v", result))
				if docSize > maxDocSize {
					maxDocSize = docSize
				}
				
				// Log large documents that might cause processing issues
				if docSize > 1000000 { // 1MB threshold
					largeDocCount++
					log.With("database", db).
						With("collection", c).
						With("doc_id", result["_id"]).
						With("doc_size_bytes", docSize).
						Infof("WARN: large document detected (%d bytes)", docSize)
				}
				
				if id, ok := result["_id"]; ok {
					lastID = id
				}
				
				processingStart := time.Now()
				msgChan <- message.From(ops.Insert, c, data.Data(result))
				processingTime := time.Since(processingStart)
				
				// Log slow document processing
				if processingTime > 1*time.Second {
					log.With("database", db).
						With("collection", c).
						With("doc_id", result["_id"]).
						With("processing_time_ms", processingTime.Milliseconds()).
						With("doc_size_bytes", docSize).
						Infof("SLOW: document processing (%d ms)", processingTime.Milliseconds())
				}
				
				result = bson.M{}
			}
			
			iterationDuration := time.Since(startTime)
			log.With("database", db).
				With("collection", c).
				With("doc_count", docCount).
				With("large_doc_count", largeDocCount).
				With("max_doc_size_bytes", maxDocSize).
				With("iteration_duration_ms", iterationDuration.Milliseconds()).
				Infof("iteration stats: processed %d docs in %d ms", docCount, iterationDuration.Milliseconds())
			
			if err := iter.Err(); err != nil {
				log.With("database", db).With("collection", c).Errorf("error reading, %s", err)
				session.Close()
				if canReissueQuery {
					log.With("database", db).With("collection", c).Errorln("attempting to reissue query")
					time.Sleep(5 * time.Second)
					continue
				}
				return
			}
			iter.Close()
			session.Close()
			return
		}
	}()
	return msgChan
}

func (r *Reader) catQuery(c string, lastID interface{}, mgoSession *mgo.Session) *mgo.Query {
	query := bson.M{}
	if f, ok := r.collectionFilters[c]; ok {
		query = bson.M(f)
	}
	if lastID != nil {
		query["_id"] = bson.M{"$gt": lastID}
	}
	return mgoSession.DB("").C(c).Find(query).Sort("_id")
}

func (r *Reader) requeryable(c string, mgoSession *mgo.Session) bool {
	db := mgoSession.DB("")
	indexes, err := db.C(c).Indexes()
	if err != nil {
		log.With("database", db.Name).With("collection", c).Errorf("unable to list indexes, %s", err)
		return false
	}
	for _, index := range indexes {
		if index.Key[0] == "_id" {
			var result bson.M
			err := db.C(c).Find(nil).Select(bson.M{"_id": 1}).One(&result)
			if err != nil {
				log.With("database", db.Name).With("collection", c).Errorf("unable to sample document, %s", err)
				break
			}
			if id, ok := result["_id"]; ok && sortable(id) {
				return true
			}
			break
		}
	}
	log.With("database", db.Name).With("collection", c).Infoln("invalid _id, any issues copying will be aborted")
	return false
}

func sortable(id interface{}) bool {
	switch id.(type) {
	case bson.ObjectId, string, float64, int64, time.Time:
		return true
	}
	return false
}

func (r *Reader) tailCollection(c string, mgoSession *mgo.Session, oplogTime bson.MongoTimestamp, out chan<- client.MessageSet, done chan struct{}) chan error {
	errc := make(chan error)
	go func() {
		defer func() {
			mgoSession.Close()
			close(errc)
		}()

		var (
			collection = mgoSession.DB("local").C("oplog.rs")
			result     oplogDoc // hold the document
			db         = mgoSession.DB("").Name
			ns         = fmt.Sprintf("%s.%s", db, c)
			query      = bson.M{"ns": ns, "ts": bson.M{"$gte": oplogTime}}
			iter       = collection.Find(query).LogReplay().Sort("$natural").Tail(r.oplogTimeout)
		)
		defer iter.Close()

		tailingStartTime := time.Now()
		docCount := 0
		largeDocCount := 0
		maxDocSize := 0
		lastActivityTime := time.Now()

		logTailStats := func(reason string) {
			tailingDuration := time.Since(tailingStartTime)
			timeSinceLastActivity := time.Since(lastActivityTime)
			log.With("db", db).
				With("collection", c).
				With("doc_count", docCount).
				With("large_doc_count", largeDocCount).
				With("max_doc_size_bytes", maxDocSize).
				With("tailing_duration_ms", tailingDuration.Milliseconds()).
				With("time_since_last_activity_ms", timeSinceLastActivity.Milliseconds()).
				With("reason", reason).
				Infof("tailing stats: processed %d docs in %d ms, last activity %d ms ago",
					docCount, tailingDuration.Milliseconds(), timeSinceLastActivity.Milliseconds())
		}

		// Log stats periodically
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		
		go func() {
			for {
				select {
				case <-ticker.C:
					logTailStats("periodic")
				case <-done:
					return
				}
			}
		}()

		for {
			log.With("db", db).
				With("oplog_timeout", r.oplogTimeout).
				Infof("tailing oplog with query %+v", query)
				
			select {
			case <-done:
				log.With("db", db).Infoln("tailing stopping...")
				logTailStats("stopping")
				return
			default:
				iterStartTime := time.Now()
				iterDocCount := 0
				
				for iter.Next(&result) {
					lastActivityTime = time.Now()
					iterDocCount++
					docCount++
					
					if result.validOp(ns) {
						var (
							doc bson.M
							err error
							op  ops.Op
						)
						switch result.Op {
						case "i":
							op = ops.Insert
							doc = result.O
						case "d":
							op = ops.Delete
							doc = result.O
						case "u":
							op = ops.Update
							getDocStart := time.Now()
							doc, err = r.getOriginalDoc(result.O2, c, mgoSession)
							getDocDuration := time.Since(getDocStart)
							
							if getDocDuration > 1*time.Second {
								log.With("ns", result.Ns).
									With("get_doc_duration_ms", getDocDuration.Milliseconds()).
									Infof("WARN: slow getOriginalDoc operation (%d ms)", getDocDuration.Milliseconds())
							}
							
							if err != nil {
								// errors aren't fatal here, but we need to send it down the pipe
								log.With("ns", result.Ns).
									With("get_doc_duration_ms", getDocDuration.Milliseconds()).
									Errorf("unable to getOriginalDoc, %s", err)
								continue
							}
						}

						docSize := len(fmt.Sprintf("%v", doc))
						if docSize > maxDocSize {
							maxDocSize = docSize
						}
						
						// Log large documents that might cause processing issues
						if docSize > 1000000 { // 1MB threshold
							largeDocCount++
							log.With("ns", result.Ns).
								With("op", result.Op).
								With("doc_size_bytes", docSize).
								Infof("WARN: large document in oplog (%d bytes)", docSize)
						}

						msg := message.From(op, c, data.Data(doc)).(*message.Base)
						msg.TS = int64(result.Ts) >> 32

						sendStart := time.Now()
						out <- client.MessageSet{
							Msg:       msg,
							Timestamp: msg.TS,
							Mode:      commitlog.Sync,
						}
						sendDuration := time.Since(sendStart)
						
						// Log slow message sending
						if sendDuration > 1*time.Second {
							log.With("ns", result.Ns).
								With("op", result.Op).
								With("doc_size_bytes", docSize).
								With("send_duration_ms", sendDuration.Milliseconds()).
								Infof("WARN: slow message sending (%d ms)", sendDuration.Milliseconds())
						}
						
						oplogTime = result.Ts
					}
					result = oplogDoc{}
				}
				
				iterDuration := time.Since(iterStartTime)
				if iterDocCount > 0 {
					log.With("db", db).
						With("collection", c).
						With("iter_doc_count", iterDocCount).
						With("iter_duration_ms", iterDuration.Milliseconds()).
						Debugf("processed %d docs in iteration in %d ms",
							iterDocCount, iterDuration.Milliseconds())
				}
			}

			if iter.Timeout() {
				log.With("db", db).Debugln("oplog iterator timeout, continuing...")
				continue
			}
			if iter.Err() != nil {
				log.With("path", db).Errorf("error tailing oplog, %s", iter.Err())
				mgoSession.Refresh()
			}

			query = bson.M{"ts": bson.M{"$gte": oplogTime}}
			log.With("db", db).
				With("collection", c).
				With("oplog_time", oplogTime).
				Debugln("recreating oplog iterator")
				
			iter = collection.Find(query).LogReplay().Tail(r.oplogTimeout)
			time.Sleep(100 * time.Millisecond)
		}

	}()
	return errc
}

// getOriginalDoc retrieves the original document from the database.
// transporter has no knowledge of update operations, all updates work as wholesale document replaces
func (r *Reader) getOriginalDoc(doc bson.M, c string, s *mgo.Session) (result bson.M, err error) {
	id, exists := doc["_id"]
	if !exists {
		return result, fmt.Errorf("can't get _id from document")
	}

	query := bson.M{}
	if f, ok := r.collectionFilters[c]; ok {
		query = bson.M(f)
	}
	query["_id"] = id

	err = s.DB("").C(c).Find(query).One(&result)
	if err != nil {
		err = fmt.Errorf("%s.%s %v %v", s.DB("").Name, c, id, err)
	}
	return
}

// oplogDoc are representations of the mongodb oplog document
// detailed here, among other places.  http://www.kchodorow.com/blog/2010/10/12/replication-internals/
type oplogDoc struct {
	Ts bson.MongoTimestamp `bson:"ts"`
	H  int64               `bson:"h"`
	V  int                 `bson:"v"`
	Op string              `bson:"op"`
	Ns string              `bson:"ns"`
	O  bson.M              `bson:"o"`
	O2 bson.M              `bson:"o2"`
}

// validOp checks to see if we're an insert, delete, or update, otherwise the
// document is skilled.
func (o *oplogDoc) validOp(ns string) bool {
	return ns == o.Ns && (o.Op == "i" || o.Op == "d" || o.Op == "u")
}

func timeAsMongoTimestamp(t time.Time) bson.MongoTimestamp {
	return bson.MongoTimestamp(t.Unix() << 32)
}

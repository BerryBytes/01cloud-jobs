/*
Copyright 2026 BerryBytes and 01cloud jobs contributors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package helper

import (
	"cloud.google.com/go/firestore"
	"context"
	"fmt"
	"github.com/berrybytes/01cloud-jobs/model"
	"log"
	"os"
	"time"
)

func CreateFirestoreClient() (*firestore.Client, error) {
	ctx := context.Background()
	var client *firestore.Client
	var err error
	for i := 1; i <= 3; i++ {
		client, err = firestore.NewClient(ctx, os.Getenv("GCLOUD_PROJECT"))
		if err != nil {
			if i == 3 {
				log.Fatalf("Error in Firestore connection \n err ====> %v", err)
			}
			log.Printf("Retrying Firestore connection = %v", i)
			time.Sleep(3 * time.Second)
		} else {
			break
		}
	}
	if err != nil {
		log.Fatalf("Could not create firestore Client: %v", err)
	}
	return client, err
}

func CloseFirestoreClient(fs *firestore.Client) {
	err := fs.Close()
	if err != nil {
		log.Printf("Could not close firestore Client: %v", err)
	}
	log.Printf("firestore Client closed")
}

func StoreEnvironmentLogs(fs *firestore.Client, data model.Log) {
	ctx := context.Background()
	_, err := fs.Collection(fmt.Sprintf("%s-%s", os.Getenv("GCLOUD_NAMESPACE"), "cron-job-log")).
		Doc(data.PodName).
		Set(ctx, data)
	if err != nil {
		fmt.Printf("err %v", err)
	}
}

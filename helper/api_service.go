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
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"

	"github.com/berrybytes/01cloud-jobs/model"
)

func StoreCronJobLogs(log model.Log) {
	postBody, _ := json.Marshal(log)
	reqBody := bytes.NewBuffer(postBody)
	resp, err := http.Post(fmt.Sprintf("%s?token=%s", os.Getenv("API_URL"), os.Getenv("API_SECRET")), "application/json", reqBody)
	if err != nil {
		fmt.Println(err)
		return
	}
	if resp.StatusCode == http.StatusOK {
		fmt.Println("Log stored")
	}
}

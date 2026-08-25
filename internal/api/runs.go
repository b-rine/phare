package api

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/b-rine/phare/internal/store"
	"github.com/b-rine/phare/internal/validate"
)

type runCreateBody struct {
	Platform   *string         `json:"platform"`
	SourceType *string         `json:"source_type"`
	ConfigJSON json.RawMessage `json:"config_json"`
	GitCommit  *string         `json:"git_commit"`
}

func (s *Server) createRun(w http.ResponseWriter, r *http.Request) {
	var body runCreateBody
	if err := s.readBody(w, r, &body); err != nil {
		s.fail(w, r, err)
		return
	}

	if body.Platform == nil {
		s.fail(w, r, &validate.Error{Msg: "platform is required"})
		return
	}
	if err := validate.Text("platform", *body.Platform); err != nil {
		s.fail(w, r, err)
		return
	}
	if body.SourceType == nil || (*body.SourceType != "real" && *body.SourceType != "sim") {
		s.fail(w, r, &validate.Error{Msg: `source_type must be one of "real", "sim"`})
		return
	}
	if body.GitCommit != nil {
		if err := validate.Text("git_commit", *body.GitCommit); err != nil {
			s.fail(w, r, err)
			return
		}
	}
	configJSON, err := validate.JSONObject("config_json", body.ConfigJSON)
	if err != nil {
		s.fail(w, r, err)
		return
	}

	run, err := s.Store.CreateRun(r.Context(), *body.Platform, *body.SourceType, configJSON, body.GitCommit)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, run)
}

func (s *Server) updateRun(w http.ResponseWriter, r *http.Request) {
	runID, ok := s.runIDFromPath(w, r)
	if !ok {
		return
	}

	// Decoded as a raw map because PATCH is the one place where "absent" and
	// "explicitly null" must differ: absent leaves the column alone, null clears
	// it. A struct with pointer fields collapses both into nil.
	var body map[string]json.RawMessage
	if err := s.readBody(w, r, &body); err != nil {
		s.fail(w, r, err)
		return
	}

	update := store.RunUpdate{}
	if raw, present := body["mark_ended"]; present {
		// json.Unmarshal treats null as a no-op, so an explicit null would
		// silently mean false. mark_ended is a non-nullable bool with a
		// default, not an optional.
		if err := json.Unmarshal(raw, &update.MarkEnded); err != nil || string(raw) == "null" {
			s.fail(w, r, &validate.Error{Msg: "mark_ended must be a boolean"})
			return
		}
	}
	if raw, present := body["ground_truth_end_pose_json"]; present {
		update.SetGroundTruth = true
		if string(raw) != "null" {
			pose, err := groundTruthPose(raw)
			if err != nil {
				s.fail(w, r, err)
				return
			}
			update.GroundTruthEndPose = pose
		}
	}

	run, err := s.Store.UpdateRun(r.Context(), runID, update)
	if errors.Is(err, store.ErrRunNotFound) {
		writeDetail(w, http.StatusNotFound, "run not found")
		return
	}
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, run)
}

// groundTruthPose requires finite x, y and z. Extra keys alongside them are
// accepted and dropped, matching the reference implementation's model.
func groundTruthPose(raw json.RawMessage) ([]byte, error) {
	var pose struct {
		X *float64 `json:"x"`
		Y *float64 `json:"y"`
		Z *float64 `json:"z"`
	}
	if err := json.Unmarshal(raw, &pose); err != nil {
		return nil, &validate.Error{Msg: "ground_truth_end_pose_json must be an object with finite x, y and z"}
	}
	x, err := validate.Float("ground_truth_end_pose_json.x", pose.X)
	if err != nil {
		return nil, err
	}
	y, err := validate.Float("ground_truth_end_pose_json.y", pose.Y)
	if err != nil {
		return nil, err
	}
	z, err := validate.Float("ground_truth_end_pose_json.z", pose.Z)
	if err != nil {
		return nil, err
	}
	return json.Marshal(map[string]float64{"x": x, "y": y, "z": z})
}

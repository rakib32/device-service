package http

import (
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/rakib/device-service/internal/domain"
	"github.com/rakib/device-service/internal/service"
)

// deviceResponse is a device as returned by the API.
type deviceResponse struct {
	ID        uuid.UUID `json:"id" format:"uuid" example:"0190a8f2-7b3c-7d4e-8f00-112233445566"`
	Name      string    `json:"name" example:"Pixel 9"`
	Brand     string    `json:"brand" example:"Google"`
	State     string    `json:"state" enums:"available,in-use,inactive" example:"available"`
	CreatedAt time.Time `json:"created_at" format:"date-time"`
	UpdatedAt time.Time `json:"updated_at" format:"date-time"`
}

func toDeviceResponse(d *domain.Device) deviceResponse {
	return deviceResponse{
		ID:        d.ID,
		Name:      d.Name,
		Brand:     d.Brand,
		State:     d.State.String(),
		CreatedAt: d.CreatedAt.UTC(),
		UpdatedAt: d.UpdatedAt.UTC(),
	}
}

// listDevicesResponse is one page of devices.
type listDevicesResponse struct {
	Items []deviceResponse `json:"items"`
	// Opaque cursor for the next page; null on the last page.
	NextCursor *string `json:"next_cursor" example:"eyJ0IjoiMjAyNi0wMS0wMlQwMzowNDowNVoiLCJpZCI6IjAxOTAuLi4ifQ"`
}

// createDeviceRequest is the body of POST /v1/devices.
type createDeviceRequest struct {
	Name  string `json:"name" validate:"required" example:"Pixel 9" minLength:"1" maxLength:"255"`
	Brand string `json:"brand" validate:"required" example:"Google" minLength:"1" maxLength:"255"`
	// Defaults to available.
	State string `json:"state,omitempty" enums:"available,in-use,inactive" example:"available"`
}

// replaceDeviceRequest is the body of PUT /v1/devices/{id}; all fields are
// required.
type replaceDeviceRequest struct {
	Name  *string `json:"name" validate:"required" example:"Pixel 9" minLength:"1" maxLength:"255"`
	Brand *string `json:"brand" validate:"required" example:"Google" minLength:"1" maxLength:"255"`
	State *string `json:"state" validate:"required" enums:"available,in-use,inactive" example:"in-use"`
}

// patchDeviceRequest is the body of PATCH /v1/devices/{id}; at least one
// field is required.
type patchDeviceRequest struct {
	Name  *string `json:"name,omitempty" example:"Pixel 9" minLength:"1" maxLength:"255"`
	Brand *string `json:"brand,omitempty" example:"Google" minLength:"1" maxLength:"255"`
	State *string `json:"state,omitempty" enums:"available,in-use,inactive" example:"inactive"`
}

// createDevice godoc
//
//	@Summary		Create a device
//	@Description	Creates a device. The state defaults to "available". id, created_at and updated_at are assigned by the server and rejected in the body.
//	@Tags			devices
//	@Accept			json
//	@Produce		json
//	@Param			device	body		createDeviceRequest	true	"Device to create"
//	@Success		201		{object}	deviceResponse
//	@Header			201		{string}	Location	"URL of the new device"
//	@Failure		400		{object}	errorResponse	"Invalid body or field"
//	@Failure		413		{object}	errorResponse	"Body too large"
//	@Failure		500		{object}	errorResponse
//	@Router			/v1/devices [post]
func (s *Server) createDevice(w http.ResponseWriter, r *http.Request) {
	var req createDeviceRequest
	if err := decodeJSON(w, r, &req); err != nil {
		s.writeError(w, r, err)
		return
	}
	in := service.CreateDeviceInput{Name: req.Name, Brand: req.Brand}
	if req.State != "" {
		st, err := domain.ParseState(req.State)
		if err != nil {
			s.writeError(w, r, err)
			return
		}
		in.State = st
	}

	d, err := s.devices.Create(r.Context(), in)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	w.Header().Set("Location", "/v1/devices/"+d.ID.String())
	writeJSON(w, http.StatusCreated, toDeviceResponse(d))
}

// getDevice godoc
//
//	@Summary	Get a device
//	@Tags		devices
//	@Produce	json
//	@Param		id	path		string	true	"Device ID"	format(uuid)
//	@Success	200	{object}	deviceResponse
//	@Failure	400	{object}	errorResponse	"Malformed ID"
//	@Failure	404	{object}	errorResponse
//	@Failure	500	{object}	errorResponse
//	@Router		/v1/devices/{id} [get]
func (s *Server) getDevice(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	d, err := s.devices.Get(r.Context(), id)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toDeviceResponse(d))
}

// listDevices godoc
//
//	@Summary		List devices
//	@Description	Lists devices newest first, optionally filtered by brand (case-insensitive exact match) and/or state. Uses keyset pagination: pass next_cursor from the previous page as cursor. The Link header carries the next page URL with the same filters.
//	@Tags			devices
//	@Produce		json
//	@Param			brand	query		string	false	"Filter by brand (case-insensitive)"
//	@Param			state	query		string	false	"Filter by state"	Enums(available, in-use, inactive)
//	@Param			limit	query		int		false	"Page size"			minimum(1)	maximum(200)	default(50)
//	@Param			cursor	query		string	false	"Cursor from a previous page's next_cursor"
//	@Success		200		{object}	listDevicesResponse
//	@Header			200		{string}	Link	"<...>; rel=\"next\" when there is a next page"
//	@Failure		400		{object}	errorResponse	"Invalid filter, limit or cursor"
//	@Failure		500		{object}	errorResponse
//	@Router			/v1/devices [get]
func (s *Server) listDevices(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	f, err := parseListFilter(q)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	page, err := s.devices.List(r.Context(), f)
	if err != nil {
		s.writeError(w, r, err)
		return
	}

	resp := listDevicesResponse{Items: make([]deviceResponse, len(page.Items))}
	for i := range page.Items {
		resp.Items[i] = toDeviceResponse(&page.Items[i])
	}
	if page.Next != nil {
		next := page.Next.Encode()
		resp.NextCursor = &next
		q.Set("cursor", next)
		w.Header().Set("Link", "<"+r.URL.Path+"?"+q.Encode()+`>; rel="next"`)
	}
	writeJSON(w, http.StatusOK, resp)
}

func parseListFilter(q url.Values) (domain.ListFilter, error) {
	var f domain.ListFilter
	if v := q.Get("brand"); v != "" {
		f.Brand = &v
	}
	if v := q.Get("state"); v != "" {
		st, err := domain.ParseState(v)
		if err != nil {
			return f, err
		}
		f.State = &st
	}
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > domain.MaxPageSize {
			return f, &domain.ValidationError{Field: "limit", Reason: "must be an integer between 1 and " + strconv.Itoa(domain.MaxPageSize)}
		}
		f.Limit = n
	}
	if v := q.Get("cursor"); v != "" {
		c, err := domain.DecodeCursor(v)
		if err != nil {
			return f, err
		}
		f.After = &c
	}
	return f, nil
}

// replaceDevice godoc
//
//	@Summary		Replace a device
//	@Description	Full update: name, brand and state are all required. Name and brand cannot change while the device is in use (sending the current values is allowed). A state change notifies subscribers.
//	@Tags			devices
//	@Accept			json
//	@Produce		json
//	@Param			id		path		string					true	"Device ID"	format(uuid)
//	@Param			device	body		replaceDeviceRequest	true	"New device data"
//	@Success		200		{object}	deviceResponse
//	@Failure		400		{object}	errorResponse	"Invalid body or field, or read-only field supplied"
//	@Failure		404		{object}	errorResponse
//	@Failure		409		{object}	errorResponse	"Name/brand change while in use"
//	@Failure		413		{object}	errorResponse	"Body too large"
//	@Failure		500		{object}	errorResponse
//	@Router			/v1/devices/{id} [put]
func (s *Server) replaceDevice(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	var req replaceDeviceRequest
	if err := decodeJSON(w, r, &req); err != nil {
		s.writeError(w, r, err)
		return
	}
	for _, f := range []struct {
		name string
		v    *string
	}{{"name", req.Name}, {"brand", req.Brand}, {"state", req.State}} {
		if f.v == nil {
			s.writeError(w, r, &domain.ValidationError{Field: f.name, Reason: "is required"})
			return
		}
	}
	s.update(w, r, id, req.Name, req.Brand, req.State)
}

// patchDevice godoc
//
//	@Summary		Partially update a device
//	@Description	Updates the supplied fields only. Name and brand cannot change while the device is in use (sending the current values is allowed). A state change notifies subscribers.
//	@Tags			devices
//	@Accept			json
//	@Produce		json
//	@Param			id		path		string				true	"Device ID"	format(uuid)
//	@Param			device	body		patchDeviceRequest	true	"Fields to update"
//	@Success		200		{object}	deviceResponse
//	@Failure		400		{object}	errorResponse	"Invalid body or field, read-only field supplied, or no field supplied"
//	@Failure		404		{object}	errorResponse
//	@Failure		409		{object}	errorResponse	"Name/brand change while in use"
//	@Failure		413		{object}	errorResponse	"Body too large"
//	@Failure		500		{object}	errorResponse
//	@Router			/v1/devices/{id} [patch]
func (s *Server) patchDevice(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	var req patchDeviceRequest
	if err := decodeJSON(w, r, &req); err != nil {
		s.writeError(w, r, err)
		return
	}
	s.update(w, r, id, req.Name, req.Brand, req.State)
}

func (s *Server) update(w http.ResponseWriter, r *http.Request, id uuid.UUID, name, brand, state *string) {
	u := domain.DeviceUpdate{Name: name, Brand: brand}
	if state != nil {
		st, err := domain.ParseState(*state)
		if err != nil {
			s.writeError(w, r, err)
			return
		}
		u.State = &st
	}
	d, err := s.devices.Update(r.Context(), id, u)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toDeviceResponse(d))
}

// deleteDevice godoc
//
//	@Summary	Delete a device
//	@Tags		devices
//	@Param		id	path	string	true	"Device ID"	format(uuid)
//	@Success	204
//	@Failure	400	{object}	errorResponse	"Malformed ID"
//	@Failure	404	{object}	errorResponse
//	@Failure	409	{object}	errorResponse	"Device is in use"
//	@Failure	500	{object}	errorResponse
//	@Router		/v1/devices/{id} [delete]
func (s *Server) deleteDevice(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	if err := s.devices.Delete(r.Context(), id); err != nil {
		s.writeError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func pathID(r *http.Request) (uuid.UUID, error) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		return uuid.Nil, &domain.ValidationError{Field: "id", Reason: "must be a UUID"}
	}
	return id, nil
}

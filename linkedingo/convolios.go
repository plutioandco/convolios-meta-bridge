package linkedingo

// Convolios additions (not upstream). Kept in one file so an upstream update only
// needs this file copied back in.

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

// SetProxy pins every request this client makes (API, realtime stream, media) to one
// address: the account's own fixed egress (docs/ANTI_BAN.md, X1).
func (c *Client) SetProxy(u *url.URL) {
	if t, ok := c.http.Transport.(*http.Transport); ok {
		t.Proxy = http.ProxyURL(u)
	}
}

// ProfileRef is the little a connection request needs about a person.
type ProfileRef struct {
	ID        string // member id "ACo..."
	PublicID  string // the vanity name in linkedin.com/in/<public id>
	FirstName string
	LastName  string
}

// ResolveProfile finds a person by their vanity name or member id, the same profile read
// linkedin.com makes when a profile page opens (and blocks.go makes before a block).
func (c *Client) ResolveProfile(ctx context.Context, identity string) (*ProfileRef, error) {
	identity = strings.TrimSpace(identity)
	if identity == "" {
		return nil, fmt.Errorf("empty profile identity")
	}
	var response struct {
		Elements []struct {
			EntityURN        URN    `json:"entityUrn"`
			PublicIdentifier string `json:"publicIdentifier"`
			FirstName        string `json:"firstName"`
			LastName         string `json:"lastName"`
		} `json:"elements"`
	}
	_, err := c.newAuthedRequest(http.MethodGet, "https://www.linkedin.com/voyager/api/identity/dash/profiles").
		WithQueryParam("q", "memberIdentity").
		WithQueryParam("memberIdentity", identity).
		WithQueryParam("decorationId", "com.linkedin.voyager.dash.deco.identity.profile.FullProfileWithEntities-35").
		WithHeader("Accept", "application/json").
		WithHeader("X-Restli-Protocol-Version", "2.0.0").
		WithCSRF().Do(ctx, &response)
	if err != nil {
		return nil, err
	}
	if len(response.Elements) != 1 || response.Elements[0].EntityURN.ID() == "" {
		return nil, &ResponseError{StatusCode: http.StatusNotFound, Code: "PROFILE_NOT_FOUND"}
	}
	e := response.Elements[0]
	return &ProfileRef{ID: e.EntityURN.ID(), PublicID: e.PublicIdentifier, FirstName: e.FirstName, LastName: e.LastName}, nil
}

// NetworkDistance answers how far a person is from the account: "DISTANCE_1" is a
// connection, "DISTANCE_2"/"DISTANCE_3"/"OUT_OF_NETWORK" are not.
func (c *Client) NetworkDistance(ctx context.Context, identity string) (string, error) {
	var response struct {
		Distance struct {
			Value string `json:"value"`
		} `json:"distance"`
		Data struct {
			Distance struct {
				Value string `json:"value"`
			} `json:"distance"`
		} `json:"data"`
	}
	_, err := c.newAuthedRequest(http.MethodGet, "https://www.linkedin.com/voyager/api/identity/profiles/"+url.PathEscape(identity)+"/networkinfo").
		WithHeader("Accept", "application/vnd.linkedin.normalized+json+2.1").
		WithCSRF().Do(ctx, &response)
	if err != nil {
		return "", err
	}
	if v := response.Data.Distance.Value; v != "" {
		return v, nil
	}
	if v := response.Distance.Value; v != "" {
		return v, nil
	}
	return "", fmt.Errorf("networkinfo answered without a distance")
}

// SendInvitation sends a connection request, with a note when one is given. LinkedIn
// answers 4xx with a code ("CANT_RESEND_YET", a weekly limit) the caller sorts.
func (c *Client) SendInvitation(ctx context.Context, member URN, note string) error {
	body := map[string]any{
		"invitee": map[string]any{"inviteeUnion": map[string]any{"memberProfile": member.AsFsdProfile().String()}},
	}
	if note != "" {
		body["customMessage"] = note
	}
	_, err := c.newAuthedRequest(http.MethodPost, "https://www.linkedin.com/voyager/api/voyagerRelationshipsDashMemberRelationships").
		WithQueryParam("action", "verifyQuotaAndCreateV2").
		WithQueryParam("decorationId", "com.linkedin.voyager.dash.deco.relationships.InvitationCreationResultWithInvitee-2").
		WithHeader("Accept", "application/vnd.linkedin.normalized+json+2.1").
		WithContentType("application/json").
		WithXLIHeaders().
		WithJSONPayload(body).
		WithCSRF().Do(ctx, nil)
	return err
}

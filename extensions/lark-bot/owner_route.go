package main

const ownerRouteKey = "owner_route"

type ownerRoute struct {
	Chat        string `json:"chat_id"`
	Tenant      string `json:"tenant_key"`
	OwnerTenant string `json:"owner_tenant,omitempty"`
}

func (r ownerRoute) valid() bool {
	return platformID(r.Chat, "oc_") && r.Tenant != ""
}

func (r ownerRoute) apply(creds *credentials) {
	creds.OwnerChat, creds.Tenant, creds.OwnerTenant = r.Chat, r.Tenant, r.OwnerTenant
}

func (c credentials) validOwnerRoute() bool {
	if c.RegisteredOwner {
		// Registration proves the owner, while the first authenticated DM
		// establishes the tenant and chat together in the inbox database.
		return c.OwnerChat == "" && c.Tenant == "" && c.OwnerTenant == ""
	}
	return (ownerRoute{Chat: c.OwnerChat, Tenant: c.Tenant}).valid()
}

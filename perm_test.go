package acclient

import (
	"testing"

	"github.com/subiz/header"
)

func TestResourceGroupPermUnion(t *testing.T) {
	inGroup := func(id string) (bool, error) { return id == "grG", nil }
	can := func(perm map[string]bool, obj header.ObjectType, action header.ObjectAction) bool {
		return CheckAgentPerm(obj, action, perm, false, false)
	}
	members := func(rows ...[2]string) []*header.ResourceGroupMember {
		out := []*header.ResourceGroupMember{}
		for _, r := range rows {
			out = append(out, &header.ResourceGroupMember{MemberId: r[0], Scopes: []string{r[1]}})
		}
		return out
	}
	cases := []struct {
		name    string
		rows    []*header.ResourceGroupMember
		manager bool
		reader  bool
	}{
		// The agent's own member row does not lower the manager role its group gives, in either order.
		{"group manager then own member", members([2]string{"grG", "account_setting"}, [2]string{"agA", "record_type_member"}), true, true},
		{"own member then group manager", members([2]string{"agA", "record_type_member"}, [2]string{"grG", "account_setting"}), true, true},
		{"everyone manager, own member", members([2]string{"agA", "record_type_member"}, [2]string{"*", "account_setting"}), true, true},
		{"own member only", members([2]string{"agA", "record_type_member"}), false, true},
		{"another group", members([2]string{"grH", "account_setting"}), false, false},
		{"another agent", members([2]string{"agB", "account_setting"}), false, false},
	}
	for _, c := range cases {
		perm, err := resourceGroupPerm("agA", c.rows, nil, inGroup)
		if err != nil {
			t.Fatal(err)
		}
		if got := can(perm, "record_type", header.UPDATE); got != c.manager {
			t.Errorf("%s: record_type update = %v, want %v", c.name, got, c.manager)
		}
		if got := can(perm, "record", header.READ); got != c.reader {
			t.Errorf("%s: record read = %v, want %v", c.name, got, c.reader)
		}
	}
	// Account-wide scopes still apply on top of the rows.
	perm, _ := resourceGroupPerm("agA", nil, []string{"account_setting"}, inGroup)
	if !can(perm, "record_type", header.UPDATE) {
		t.Error("account_setting lost in a resource group")
	}
}

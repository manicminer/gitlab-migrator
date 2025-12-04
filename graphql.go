package main

import (
	"context"
	"fmt"

	"github.com/shurcooL/githubv4"
	"golang.org/x/oauth2"
)

// GraphQL client for GitHub Projects v2 API
var ghGraphQL *githubv4.Client

func initGraphQLClient() {
	src := oauth2.StaticTokenSource(
		&oauth2.Token{AccessToken: githubToken},
	)
	httpClient := oauth2.NewClient(context.Background(), src)
	ghGraphQL = githubv4.NewClient(httpClient)
}

// getOwnerNodeID returns the Node ID for the repository owner (user or organization)
func getOwnerNodeID(ctx context.Context, owner string) (string, bool, error) {
	// First try as organization
	var orgQuery struct {
		Organization struct {
			ID githubv4.ID
		} `graphql:"organization(login: $login)"`
	}

	orgVariables := map[string]interface{}{
		"login": githubv4.String(owner),
	}

	if err := ghGraphQL.Query(ctx, &orgQuery, orgVariables); err == nil {
		return string(orgQuery.Organization.ID.(string)), true, nil
	}

	// Try as user
	var userQuery struct {
		User struct {
			ID githubv4.ID
		} `graphql:"user(login: $login)"`
	}

	userVariables := map[string]interface{}{
		"login": githubv4.String(owner),
	}

	if err := ghGraphQL.Query(ctx, &userQuery, userVariables); err != nil {
		return "", false, fmt.Errorf("getting owner node ID: %v", err)
	}

	return string(userQuery.User.ID.(string)), false, nil
}

// createProject creates a new GitHub Project v2
func createProject(ctx context.Context, ownerID string, title string, isOrg bool) (string, error) {
	if isOrg {
		var mutation struct {
			CreateProjectV2 struct {
				ProjectV2 struct {
					ID githubv4.ID
				}
			} `graphql:"createProjectV2(input: $input)"`
		}

		input := githubv4.CreateProjectV2Input{
			OwnerID: githubv4.ID(ownerID),
			Title:   githubv4.String(title),
		}

		if err := ghGraphQL.Mutate(ctx, &mutation, input, nil); err != nil {
			return "", fmt.Errorf("creating project: %v", err)
		}

		return string(mutation.CreateProjectV2.ProjectV2.ID.(string)), nil
	}

	// For user projects
	var mutation struct {
		CreateProjectV2 struct {
			ProjectV2 struct {
				ID githubv4.ID
			}
		} `graphql:"createProjectV2(input: $input)"`
	}

	input := githubv4.CreateProjectV2Input{
		OwnerID: githubv4.ID(ownerID),
		Title:   githubv4.String(title),
	}

	if err := ghGraphQL.Mutate(ctx, &mutation, input, nil); err != nil {
		return "", fmt.Errorf("creating project: %v", err)
	}

	return string(mutation.CreateProjectV2.ProjectV2.ID.(string)), nil
}

// ProjectField represents a field in a GitHub Project
type ProjectField struct {
	ID      string
	Name    string
	Options []ProjectFieldOption
}

// ProjectFieldOption represents an option for a single-select field
type ProjectFieldOption struct {
	ID   string
	Name string
}

// getProjectStatusField returns the Status field for a project
func getProjectStatusField(ctx context.Context, projectID string) (*ProjectField, error) {
	var query struct {
		Node struct {
			ProjectV2 struct {
				Field struct {
					ProjectV2SingleSelectField struct {
						ID      githubv4.ID
						Name    githubv4.String
						Options []struct {
							ID   githubv4.ID
							Name githubv4.String
						}
					} `graphql:"... on ProjectV2SingleSelectField"`
				} `graphql:"field(name: \"Status\")"`
			} `graphql:"... on ProjectV2"`
		} `graphql:"node(id: $id)"`
	}

	variables := map[string]interface{}{
		"id": githubv4.ID(projectID),
	}

	if err := ghGraphQL.Query(ctx, &query, variables); err != nil {
		return nil, fmt.Errorf("getting status field: %v", err)
	}

	field := &ProjectField{
		ID:   string(query.Node.ProjectV2.Field.ProjectV2SingleSelectField.ID.(string)),
		Name: string(query.Node.ProjectV2.Field.ProjectV2SingleSelectField.Name),
	}

	for _, opt := range query.Node.ProjectV2.Field.ProjectV2SingleSelectField.Options {
		field.Options = append(field.Options, ProjectFieldOption{
			ID:   string(opt.ID.(string)),
			Name: string(opt.Name),
		})
	}

	return field, nil
}

// addItemToProject adds an issue or PR to a project
func addItemToProject(ctx context.Context, projectID string, contentID string) (string, error) {
	var mutation struct {
		AddProjectV2ItemByID struct {
			Item struct {
				ID githubv4.ID
			}
		} `graphql:"addProjectV2ItemById(input: $input)"`
	}

	input := githubv4.AddProjectV2ItemByIdInput{
		ProjectID: githubv4.ID(projectID),
		ContentID: githubv4.ID(contentID),
	}

	if err := ghGraphQL.Mutate(ctx, &mutation, input, nil); err != nil {
		return "", fmt.Errorf("adding item to project: %v", err)
	}

	return string(mutation.AddProjectV2ItemByID.Item.ID.(string)), nil
}

// updateItemFieldValue updates a field value for an item in a project
func updateItemFieldValue(ctx context.Context, projectID, itemID, fieldID, optionID string) error {
	var mutation struct {
		UpdateProjectV2ItemFieldValue struct {
			ProjectV2Item struct {
				ID githubv4.ID
			}
		} `graphql:"updateProjectV2ItemFieldValue(input: $input)"`
	}

	input := githubv4.UpdateProjectV2ItemFieldValueInput{
		ProjectID: githubv4.ID(projectID),
		ItemID:    githubv4.ID(itemID),
		FieldID:   githubv4.ID(fieldID),
		Value: githubv4.ProjectV2FieldValue{
			SingleSelectOptionID: (*githubv4.String)(&optionID),
		},
	}

	if err := ghGraphQL.Mutate(ctx, &mutation, input, nil); err != nil {
		return fmt.Errorf("updating field value: %v", err)
	}

	return nil
}

// findExistingProject searches for an existing project with the given title
func findExistingProject(ctx context.Context, owner string, title string, isOrg bool) (string, error) {
	if isOrg {
		var query struct {
			Organization struct {
				ProjectsV2 struct {
					Nodes []struct {
						ID    githubv4.ID
						Title githubv4.String
					}
				} `graphql:"projectsV2(first: 100)"`
			} `graphql:"organization(login: $login)"`
		}

		variables := map[string]interface{}{
			"login": githubv4.String(owner),
		}

		if err := ghGraphQL.Query(ctx, &query, variables); err != nil {
			return "", fmt.Errorf("listing projects: %v", err)
		}

		for _, proj := range query.Organization.ProjectsV2.Nodes {
			if string(proj.Title) == title {
				return string(proj.ID.(string)), nil
			}
		}

		return "", nil
	}

	// For user
	var query struct {
		User struct {
			ProjectsV2 struct {
				Nodes []struct {
					ID    githubv4.ID
					Title githubv4.String
				}
			} `graphql:"projectsV2(first: 100)"`
		} `graphql:"user(login: $login)"`
	}

	variables := map[string]interface{}{
		"login": githubv4.String(owner),
	}

	if err := ghGraphQL.Query(ctx, &query, variables); err != nil {
		return "", fmt.Errorf("listing projects: %v", err)
	}

	for _, proj := range query.User.ProjectsV2.Nodes {
		if string(proj.Title) == title {
			return string(proj.ID.(string)), nil
		}
	}

	return "", nil
}

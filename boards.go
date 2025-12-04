package main

import (
	"context"
	"fmt"
	"strings"

	"github.com/xanzy/go-gitlab"
)

func (p *project) migrateBoards(ctx context.Context) error {
	logger.Info("migrating issue boards to GitHub Projects", "name", p.gitlabPath[1], "group", p.gitlabPath[0])

	// Initialize GraphQL client if not already done
	if ghGraphQL == nil {
		initGraphQLClient()
	}

	// Get owner node ID (organization or user)
	ownerNodeID, isOrg, err := getOwnerNodeID(ctx, p.githubPath[0])
	if err != nil {
		return fmt.Errorf("getting owner node ID: %v", err)
	}

	logger.Debug("got owner node ID", "owner", p.githubPath[0], "node_id", ownerNodeID, "is_org", isOrg)

	// Fetch all GitLab boards
	var boards []*gitlab.IssueBoard
	opts := &gitlab.ListIssueBoardsOptions{}

	for {
		result, resp, err := gl.Boards.ListIssueBoards(p.project.ID, opts)
		if err != nil {
			return fmt.Errorf("listing gitlab boards: %v", err)
		}

		boards = append(boards, result...)

		if resp.NextPage == 0 {
			break
		}

		opts.Page = resp.NextPage
	}

	logger.Debug("found GitLab boards", "count", len(boards))

	for _, board := range boards {
		if board == nil {
			continue
		}

		// Check for context cancellation
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("migrating boards: %v", err)
		}

		if err := p.migrateBoard(ctx, board, ownerNodeID, isOrg); err != nil {
			sendErr(fmt.Errorf("migrating board %s: %v", board.Name, err))
		}
	}

	logger.Info("migrated issue boards to GitHub Projects", "name", p.gitlabPath[1], "group", p.gitlabPath[0])

	return nil
}

func (p *project) migrateBoard(ctx context.Context, board *gitlab.IssueBoard, ownerNodeID string, isOrg bool) error {
	projectTitle := fmt.Sprintf("%s - %s", p.gitlabPath[1], board.Name)

	logger.Debug("migrating board", "name", board.Name, "project_title", projectTitle)

	// Check if project already exists
	projectID, err := findExistingProject(ctx, p.githubPath[0], projectTitle, isOrg)
	if err != nil {
		return fmt.Errorf("checking for existing project: %v", err)
	}

	if projectID == "" {
		// Create new project
		logger.Info("creating GitHub Project", "title", projectTitle)
		projectID, err = createProject(ctx, ownerNodeID, projectTitle, isOrg)
		if err != nil {
			return fmt.Errorf("creating project: %v", err)
		}
	} else {
		logger.Debug("found existing project", "title", projectTitle, "project_id", projectID)
	}

	// Get the board lists (columns)
	var lists []*gitlab.BoardList
	listOpts := &gitlab.GetIssueBoardListsOptions{}

	for {
		result, resp, err := gl.Boards.GetIssueBoardLists(p.project.ID, board.ID, listOpts)
		if err != nil {
			return fmt.Errorf("listing board lists: %v", err)
		}

		lists = append(lists, result...)

		if resp.NextPage == 0 {
			break
		}

		listOpts.Page = resp.NextPage
	}

	logger.Debug("found board lists", "count", len(lists))

	// Get the project's Status field
	statusField, err := getProjectStatusField(ctx, projectID)
	if err != nil {
		logger.Warn("could not get Status field for project, items will be added without status", "error", err)
	}

	// Build a map of status options (case-insensitive lookup)
	statusOptions := make(map[string]string) // lowercase label name -> option ID
	if statusField != nil {
		for _, opt := range statusField.Options {
			statusOptions[strings.ToLower(opt.Name)] = opt.ID
		}
	}

	// For each list, find issues with the corresponding label and add them to the project
	for _, list := range lists {
		if list == nil || list.Label == nil {
			continue
		}

		logger.Debug("processing board list", "list_label", list.Label.Name)

		// Get the GitHub label name for this list
		githubLabelName := getGithubLabelName(list.Label.Name)

		// Find issues with this label
		issueOpts := &gitlab.ListProjectIssuesOptions{
			Labels:  &gitlab.LabelOptions{list.Label.Name},
			OrderBy: pointer("created_at"),
			Sort:    pointer("asc"),
			ListOptions: gitlab.ListOptions{
				PerPage: 100,
			},
		}

		var issues []*gitlab.Issue
		for {
			result, resp, err := gl.Issues.ListProjectIssues(p.project.ID, issueOpts)
			if err != nil {
				sendErr(fmt.Errorf("listing issues for label %s: %v", list.Label.Name, err))
				break
			}

			issues = append(issues, result...)

			if resp.NextPage == 0 {
				break
			}

			issueOpts.Page = resp.NextPage
		}

		logger.Debug("found issues for list", "list_label", list.Label.Name, "count", len(issues))

		for _, issue := range issues {
			if issue == nil {
				continue
			}

			// Get the GitHub issue node ID from cache
			nodeID := cache.getIssueNodeIDMapping(issue.IID)
			if nodeID == "" {
				logger.Trace("issue not found in cache, skipping", "gitlab_issue_iid", issue.IID)
				continue
			}

			// Add issue to project
			logger.Trace("adding issue to project", "gitlab_issue_iid", issue.IID, "node_id", nodeID)
			itemID, err := addItemToProject(ctx, projectID, nodeID)
			if err != nil {
				sendErr(fmt.Errorf("adding issue %d to project: %v", issue.IID, err))
				continue
			}

			// Set the status if we have a matching option (case-insensitive)
			if statusField != nil {
				// Try matching the label name against status options
				labelLower := strings.ToLower(githubLabelName)
				if optionID, ok := statusOptions[labelLower]; ok {
					if err := updateItemFieldValue(ctx, projectID, itemID, statusField.ID, optionID); err != nil {
						sendErr(fmt.Errorf("setting status for issue %d: %v", issue.IID, err))
					}
				} else {
					logger.Trace("no matching status option for label", "label", githubLabelName, "available_options", statusField.Options)
				}
			}
		}
	}

	return nil
}

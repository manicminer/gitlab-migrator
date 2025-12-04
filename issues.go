package main

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/go-github/v74/github"
	"github.com/xanzy/go-gitlab"
)

func (p *project) migrateMilestones(ctx context.Context) error {
	logger.Info("migrating milestones from GitLab to GitHub", "name", p.gitlabPath[1], "group", p.gitlabPath[0])

	// Fetch all GitLab milestones
	var gitlabMilestones []*gitlab.Milestone
	opts := &gitlab.ListMilestonesOptions{
		ListOptions: gitlab.ListOptions{PerPage: 100},
	}

	for {
		result, resp, err := gl.Milestones.ListMilestones(p.project.ID, opts)
		if err != nil {
			return fmt.Errorf("listing gitlab milestones: %v", err)
		}

		gitlabMilestones = append(gitlabMilestones, result...)

		if resp.NextPage == 0 {
			break
		}

		opts.Page = resp.NextPage
	}

	logger.Debug("found GitLab milestones", "count", len(gitlabMilestones))

	// Fetch existing GitHub milestones
	var githubMilestones []*github.Milestone
	ghOpts := &github.MilestoneListOptions{
		State:       "all",
		ListOptions: github.ListOptions{PerPage: 100},
	}

	for {
		result, resp, err := gh.Issues.ListMilestones(ctx, p.githubPath[0], p.githubPath[1], ghOpts)
		if err != nil {
			return fmt.Errorf("listing github milestones: %v", err)
		}

		githubMilestones = append(githubMilestones, result...)

		if resp.NextPage == 0 {
			break
		}

		ghOpts.Page = resp.NextPage
	}

	// Build a map of existing GitHub milestones (by title)
	existingMilestones := make(map[string]*github.Milestone)
	for _, milestone := range githubMilestones {
		if milestone.Title != nil {
			existingMilestones[*milestone.Title] = milestone
		}
	}

	var createdCount, skippedCount int

	for _, glMilestone := range gitlabMilestones {
		if glMilestone == nil {
			continue
		}

		// Check for context cancellation
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("migrating milestones: %v", err)
		}

		// Check if milestone already exists
		if existingMilestone, ok := existingMilestones[glMilestone.Title]; ok {
			// Store the mapping
			cache.setMilestoneMapping(glMilestone.ID, *existingMilestone.Number)
			logger.Trace("milestone already exists", "title", glMilestone.Title)
			skippedCount++
			continue
		}

		// Create new milestone
		logger.Debug("creating milestone", "title", glMilestone.Title)
		state := "open"
		if glMilestone.State == "closed" {
			state = "closed"
		}

		newMilestone := &github.Milestone{
			Title:       &glMilestone.Title,
			Description: &glMilestone.Description,
			State:       &state,
		}

		// Set due date if present
		if glMilestone.DueDate != nil {
			dueDate := time.Time(*glMilestone.DueDate)
			newMilestone.DueOn = &github.Timestamp{Time: dueDate}
		}

		created, _, err := gh.Issues.CreateMilestone(ctx, p.githubPath[0], p.githubPath[1], newMilestone)
		if err != nil {
			sendErr(fmt.Errorf("creating milestone %s: %v", glMilestone.Title, err))
			continue
		}

		// Store the mapping
		cache.setMilestoneMapping(glMilestone.ID, *created.Number)
		createdCount++
	}

	logger.Info("migrated milestones from GitLab to GitHub", "name", p.gitlabPath[1], "group", p.gitlabPath[0], "created", createdCount, "skipped", skippedCount)

	return nil
}

func (p *project) migrateIssues(ctx context.Context) {
	var issues []*gitlab.Issue

	opts := &gitlab.ListProjectIssuesOptions{
		OrderBy: pointer("created_at"),
		Sort:    pointer("asc"),
		ListOptions: gitlab.ListOptions{
			PerPage: 100,
		},
	}

	if issuesMaxAge > 0 {
		opts.CreatedAfter = pointer(time.Now().AddDate(0, 0, -issuesMaxAge))
	}

	logger.Debug("retrieving GitLab issues", "name", p.gitlabPath[1], "group", p.gitlabPath[0], "project_id", p.project.ID)
	for {
		result, resp, err := gl.Issues.ListProjectIssues(p.project.ID, opts)
		if err != nil {
			sendErr(fmt.Errorf("retrieving gitlab issues: %v", err))
			return
		}

		issues = append(issues, result...)

		if resp.NextPage == 0 {
			break
		}

		opts.Page = resp.NextPage
	}

	var successCount, failureCount int
	totalCount := len(issues)
	logger.Info("migrating issues from GitLab to GitHub", "name", p.gitlabPath[1], "group", p.gitlabPath[0], "count", totalCount)

	for _, issue := range issues {
		if issue == nil {
			continue
		}

		if ok, err := p.migrateIssue(ctx, issue); err != nil {
			sendErr(err)
			failureCount++
		} else if ok {
			successCount++
		}
	}

	skippedCount := totalCount - successCount - failureCount
	logger.Info("migrated issues from GitLab to GitHub", "name", p.gitlabPath[1], "group", p.gitlabPath[0], "successful", successCount, "failed", failureCount, "skipped", skippedCount)
}

func (p *project) migrateIssue(ctx context.Context, issue *gitlab.Issue) (bool, error) {
	// Check for context cancellation
	if err := ctx.Err(); err != nil {
		return false, fmt.Errorf("preparing to migrate issue: %v", err)
	}

	var githubIssue *github.Issue

	// Search for existing GitHub issue by GitLab Issue marker
	logger.Debug("searching for existing issue", "owner", p.githubPath[0], "repo", p.githubPath[1], "gitlab_issue_iid", issue.IID)
	query := fmt.Sprintf("repo:%s/%s is:issue \"**GitLab Issue** | [#%d]\"", p.githubPath[0], p.githubPath[1], issue.IID)
	searchResult, err := getGithubSearchResults(ctx, query)
	if err != nil {
		return false, fmt.Errorf("searching for issue: %v", err)
	}

	for _, result := range searchResult.Issues {
		if result != nil && !result.IsPullRequest() {
			if strings.Contains(result.GetBody(), fmt.Sprintf("**GitLab Issue** | [#%d]", issue.IID)) {
				logger.Debug("found existing issue", "owner", p.githubPath[0], "repo", p.githubPath[1], "issue_number", result.GetNumber())
				githubIssue = result
				break
			}
		}
	}

	// Get author information
	githubAuthorName := issue.Author.Name
	if issue.Author.Username != "" {
		author, err := getGitlabUser(issue.Author.Username)
		if err != nil {
			sendErr(fmt.Errorf("retrieving gitlab user: %v", err))
		} else if author.WebsiteURL != "" {
			githubAuthorName = "@" + strings.TrimPrefix(strings.ToLower(author.WebsiteURL), "https://github.com/")
		}
	}

	// Convert labels
	githubLabels := make([]string, 0, len(issue.Labels))
	for _, label := range issue.Labels {
		githubLabels = append(githubLabels, getGithubLabelName(label))
	}

	// Build description
	description := issue.Description
	if strings.TrimSpace(description) == "" {
		description = "_No description_"
	}

	closeDate := ""
	if issue.State == "closed" && issue.ClosedAt != nil {
		closeDate = fmt.Sprintf("\n> | **Date Originally Closed** | %s |", issue.ClosedAt.Format(dateFormat))
	}

	issueTitle := issue.Title
	if len(issueTitle) > 40 {
		issueTitle = issueTitle[:40] + "..."
	}

	body := fmt.Sprintf(`> [!NOTE]
> This issue was migrated from GitLab
>
> |      |      |
> | ---- | ---- |
> | **Original Author** | %[1]s |
> | **GitLab Project** | [%[4]s/%[5]s](https://%[8]s/%[4]s/%[5]s) |
> | **GitLab Issue** | [#%[2]d](https://%[8]s/%[4]s/%[5]s/-/issues/%[2]d) |
> | **Date Originally Opened** | %[6]s |%[7]s
> |      |      |
>

## Original Description

%[3]s`, githubAuthorName, issue.IID, description, p.gitlabPath[0], p.gitlabPath[1], issue.CreatedAt.Format(dateFormat), closeDate, gitlabDomain)

	if githubIssue == nil {
		// Create new issue
		logger.Info("creating issue", "owner", p.githubPath[0], "repo", p.githubPath[1], "gitlab_issue_iid", issue.IID)

		newIssue := &github.IssueRequest{
			Title:  &issue.Title,
			Body:   &body,
			Labels: &githubLabels,
		}

		// Set milestone if present
		if issue.Milestone != nil {
			if githubMilestoneNumber := cache.getMilestoneMapping(issue.Milestone.ID); githubMilestoneNumber > 0 {
				newIssue.Milestone = &githubMilestoneNumber
			}
		}

		// Set assignees
		if len(issue.Assignees) > 0 {
			assignees := make([]string, 0)
			for _, assignee := range issue.Assignees {
				if assignee.Username != "" {
					glUser, err := getGitlabUser(assignee.Username)
					if err != nil {
						sendErr(fmt.Errorf("retrieving gitlab user for assignee: %v", err))
						continue
					}
					if glUser.WebsiteURL != "" {
						// Extract GitHub username from website URL
						ghUsername := strings.TrimPrefix(strings.ToLower(glUser.WebsiteURL), "https://github.com/")
						ghUsername = strings.TrimSuffix(ghUsername, "/")
						if ghUsername != "" && !strings.Contains(ghUsername, "/") {
							assignees = append(assignees, ghUsername)
						}
					}
				}
			}
			if len(assignees) > 0 {
				newIssue.Assignees = &assignees
			}
		}

		created, _, err := gh.Issues.Create(ctx, p.githubPath[0], p.githubPath[1], newIssue)
		if err != nil {
			return false, fmt.Errorf("creating issue: %v", err)
		}

		githubIssue = created

		// Close if needed
		if issue.State == "closed" {
			logger.Debug("closing issue", "owner", p.githubPath[0], "repo", p.githubPath[1], "issue_number", githubIssue.GetNumber())
			closed := "closed"
			updateIssue := &github.IssueRequest{
				State: &closed,
			}
			if githubIssue, _, err = gh.Issues.Edit(ctx, p.githubPath[0], p.githubPath[1], githubIssue.GetNumber(), updateIssue); err != nil {
				return false, fmt.Errorf("closing issue: %v", err)
			}
		}
	} else {
		// Update existing issue if needed
		needsUpdate := false
		updateIssue := &github.IssueRequest{}

		if githubIssue.Title == nil || *githubIssue.Title != issue.Title {
			updateIssue.Title = &issue.Title
			needsUpdate = true
		}
		if githubIssue.Body == nil || *githubIssue.Body != body {
			updateIssue.Body = &body
			needsUpdate = true
		}

		// Check state
		githubState := "open"
		if issue.State == "closed" {
			githubState = "closed"
		}
		if githubIssue.State == nil || *githubIssue.State != githubState {
			updateIssue.State = &githubState
			needsUpdate = true
		}

		// Always sync labels on update
		updateIssue.Labels = &githubLabels

		// Sync milestone on update
		if issue.Milestone != nil {
			if githubMilestoneNumber := cache.getMilestoneMapping(issue.Milestone.ID); githubMilestoneNumber > 0 {
				updateIssue.Milestone = &githubMilestoneNumber
			}
		} else {
			// Clear milestone if not set in GitLab
			zero := 0
			updateIssue.Milestone = &zero
		}

		// Sync assignees on update
		assignees := make([]string, 0)
		for _, assignee := range issue.Assignees {
			if assignee.Username != "" {
				glUser, err := getGitlabUser(assignee.Username)
				if err != nil {
					sendErr(fmt.Errorf("retrieving gitlab user for assignee: %v", err))
					continue
				}
				if glUser.WebsiteURL != "" {
					ghUsername := strings.TrimPrefix(strings.ToLower(glUser.WebsiteURL), "https://github.com/")
					ghUsername = strings.TrimSuffix(ghUsername, "/")
					if ghUsername != "" && !strings.Contains(ghUsername, "/") {
						assignees = append(assignees, ghUsername)
					}
				}
			}
		}
		updateIssue.Assignees = &assignees

		// Always do the update to sync labels/assignees/milestone even if title/body/state unchanged
		logger.Debug("syncing issue", "owner", p.githubPath[0], "repo", p.githubPath[1], "issue_number", githubIssue.GetNumber(), "needs_content_update", needsUpdate)
		if githubIssue, _, err = gh.Issues.Edit(ctx, p.githubPath[0], p.githubPath[1], githubIssue.GetNumber(), updateIssue); err != nil {
			return false, fmt.Errorf("updating issue: %v", err)
		}
	}

	// Store the mappings for later use (boards)
	cache.setIssueNumberMapping(issue.IID, githubIssue.GetNumber())
	if githubIssue.NodeID != nil {
		cache.setIssueNodeIDMapping(issue.IID, *githubIssue.NodeID)
	}

	// Migrate comments (non-fatal - issue was still created/updated successfully)
	if err := p.migrateIssueComments(ctx, issue, githubIssue); err != nil {
		sendErr(fmt.Errorf("migrating comments for issue %d: %v", issue.IID, err))
	}

	return true, nil
}

func (p *project) migrateIssueComments(ctx context.Context, glIssue *gitlab.Issue, ghIssue *github.Issue) error {
	var comments []*gitlab.Note
	opts := &gitlab.ListIssueNotesOptions{
		OrderBy: pointer("created_at"),
		Sort:    pointer("asc"),
		ListOptions: gitlab.ListOptions{
			PerPage: 100,
		},
	}

	logger.Debug("retrieving GitLab issue comments", "name", p.gitlabPath[1], "group", p.gitlabPath[0], "project_id", p.project.ID, "issue_iid", glIssue.IID)
	for {
		result, resp, err := gl.Notes.ListIssueNotes(p.project.ID, glIssue.IID, opts)
		if err != nil {
			return fmt.Errorf("listing issue notes: %v", err)
		}

		comments = append(comments, result...)

		if resp.NextPage == 0 {
			break
		}

		opts.Page = resp.NextPage
	}

	// Get existing GitHub comments
	logger.Debug("retrieving GitHub issue comments", "owner", p.githubPath[0], "repo", p.githubPath[1], "issue_number", ghIssue.GetNumber())
	prComments, _, err := gh.Issues.ListComments(ctx, p.githubPath[0], p.githubPath[1], ghIssue.GetNumber(), &github.IssueListCommentsOptions{Sort: pointer("created"), Direction: pointer("asc")})
	if err != nil {
		return fmt.Errorf("listing issue comments: %v", err)
	}

	logger.Debug("migrating issue comments from GitLab to GitHub", "owner", p.githubPath[0], "repo", p.githubPath[1], "issue_number", ghIssue.GetNumber(), "count", len(comments))

	for _, comment := range comments {
		if comment == nil || comment.System {
			continue
		}

		githubCommentAuthorName := comment.Author.Name
		if comment.Author.Username != "" {
			commentAuthor, err := getGitlabUser(comment.Author.Username)
			if err != nil {
				sendErr(fmt.Errorf("retrieving gitlab user: %v", err))
			} else if commentAuthor.WebsiteURL != "" {
				githubCommentAuthorName = "@" + strings.TrimPrefix(strings.ToLower(commentAuthor.WebsiteURL), "https://github.com/")
			}
		}

		commentBody := fmt.Sprintf(`> [!NOTE]
> This comment was migrated from GitLab
>
> |      |      |
> | ---- | ---- |
> | **Original Author** | %[1]s |
> | **Note ID** | %[2]d |
> | **Date Originally Created** | %[3]s |
> |      |      |
>

## Original Comment

%[4]s`, githubCommentAuthorName, comment.ID, comment.CreatedAt.Format(dateFormat), comment.Body)

		foundExistingComment := false
		for _, ghComment := range prComments {
			if ghComment == nil {
				continue
			}

			if strings.Contains(ghComment.GetBody(), fmt.Sprintf("**Note ID** | %d", comment.ID)) {
				foundExistingComment = true

				if ghComment.Body == nil || *ghComment.Body != commentBody {
					logger.Debug("updating issue comment", "owner", p.githubPath[0], "repo", p.githubPath[1], "issue_number", ghIssue.GetNumber(), "comment_id", ghComment.GetID())
					ghComment.Body = &commentBody
					if _, _, err = gh.Issues.EditComment(ctx, p.githubPath[0], p.githubPath[1], ghComment.GetID(), ghComment); err != nil {
						return fmt.Errorf("updating issue comment: %v", err)
					}
				} else {
					logger.Trace("existing issue comment is up-to-date", "owner", p.githubPath[0], "repo", p.githubPath[1], "issue_number", ghIssue.GetNumber(), "comment_id", ghComment.GetID())
				}
				break
			}
		}

		if !foundExistingComment {
			logger.Debug("creating issue comment", "owner", p.githubPath[0], "repo", p.githubPath[1], "issue_number", ghIssue.GetNumber())
			newComment := github.IssueComment{
				Body: &commentBody,
			}
			if _, _, err = gh.Issues.CreateComment(ctx, p.githubPath[0], p.githubPath[1], ghIssue.GetNumber(), &newComment); err != nil {
				return fmt.Errorf("creating issue comment: %v", err)
			}
		}
	}

	return nil
}

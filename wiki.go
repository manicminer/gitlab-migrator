package main

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/go-git/go-billy/v5/memfs"
	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/config"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/storage/memory"
)

func (p *project) migrateWiki(ctx context.Context) error {
	logger.Info("migrating wiki from GitLab to GitHub", "name", p.gitlabPath[1], "group", p.gitlabPath[0])

	// Construct GitLab wiki URL
	// GitLab wiki repos are at: project-url.wiki.git
	gitlabWikiUrl := strings.TrimSuffix(p.project.HTTPURLToRepo, ".git") + ".wiki.git"

	wikiCloneUrl, err := url.Parse(gitlabWikiUrl)
	if err != nil {
		return fmt.Errorf("parsing wiki clone URL: %v", err)
	}
	wikiCloneUrl.User = url.UserPassword("oauth2", gitlabToken)
	wikiCloneUrlWithCredentials := wikiCloneUrl.String()

	logger.Debug("cloning GitLab wiki", "url", gitlabWikiUrl)

	// In-memory filesystem for wiki operations
	fs := memfs.New()

	// Try to clone the wiki - it may not exist
	wikiRepo, err := git.CloneContext(ctx, memory.NewStorage(), fs, &git.CloneOptions{
		URL:        wikiCloneUrlWithCredentials,
		Auth:       nil,
		RemoteName: "gitlab",
		Depth:      1, // Shallow clone - only current content
	})
	if err != nil {
		if strings.Contains(err.Error(), "repository not found") ||
			strings.Contains(err.Error(), "not found") ||
			strings.Contains(err.Error(), "empty") {
			logger.Info("GitLab wiki does not exist or is empty, skipping", "name", p.gitlabPath[1], "group", p.gitlabPath[0])
			return nil
		}
		return fmt.Errorf("cloning gitlab wiki: %v", err)
	}

	// Check if wiki has any content
	head, err := wikiRepo.Head()
	if err != nil {
		logger.Info("GitLab wiki is empty, skipping", "name", p.gitlabPath[1], "group", p.gitlabPath[0])
		return nil
	}

	logger.Debug("GitLab wiki cloned successfully", "head", head.Hash().String())

	// GitHub wiki URL
	// GitHub wikis are at: github.com/owner/repo.wiki.git
	githubWikiUrl := fmt.Sprintf("https://%s/%s/%s.wiki.git", githubDomain, p.githubPath[0], p.githubPath[1])
	githubWikiUrlWithCredentials := fmt.Sprintf("https://%s:%s@%s/%s/%s.wiki.git", githubUser, githubToken, githubDomain, p.githubPath[0], p.githubPath[1])

	// First, we need to initialize the GitHub wiki by creating an initial page
	// GitHub wikis don't exist until a page is created
	logger.Debug("initializing GitHub wiki with placeholder page")

	// Try to create a placeholder page using the GitHub API
	// Note: GitHub doesn't have a wiki API, so we need to initialize it by pushing
	// We'll try pushing directly, and if it fails because the wiki doesn't exist,
	// we'll need to handle it

	logger.Debug("adding GitHub wiki remote", "url", githubWikiUrl)
	_, err = wikiRepo.CreateRemote(&config.RemoteConfig{
		Name: "github",
		URLs: []string{githubWikiUrlWithCredentials},
	})
	if err != nil {
		return fmt.Errorf("adding github wiki remote: %v", err)
	}

	// Get the current branch name
	branchRef := head.Name()
	if branchRef == "" || !branchRef.IsBranch() {
		// Default to main if we can't determine the branch
		branchRef = plumbing.NewBranchReferenceName("main")
	}

	logger.Debug("force-pushing wiki to GitHub", "branch", branchRef.Short())
	err = wikiRepo.PushContext(ctx, &git.PushOptions{
		RemoteName: "github",
		Force:      true,
		RefSpecs: []config.RefSpec{
			config.RefSpec(fmt.Sprintf("+%s:refs/heads/master", branchRef)),
		},
	})
	if err != nil {
		if errors.Is(err, git.NoErrAlreadyUpToDate) {
			logger.Debug("wiki already up-to-date on GitHub", "name", p.gitlabPath[1], "group", p.gitlabPath[0])
		} else if strings.Contains(err.Error(), "repository not found") {
			// GitHub wiki hasn't been initialized - need to create a page first
			logger.Warn("GitHub wiki not initialized. Please create at least one wiki page on GitHub first, then run migration again.", "name", p.gitlabPath[1], "group", p.gitlabPath[0])
			return fmt.Errorf("github wiki not initialized: please create at least one page on GitHub wiki first")
		} else {
			return fmt.Errorf("pushing to github wiki: %v", err)
		}
	}

	logger.Info("migrated wiki from GitLab to GitHub", "name", p.gitlabPath[1], "group", p.gitlabPath[0])

	return nil
}

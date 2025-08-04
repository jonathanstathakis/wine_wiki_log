# Wine-Wiki Dev Log

## Integration of Airflow for Management of ETL Tasks

date: 2025-06-26T13:42:33

There are currently 2 pipelines that feed wine data into the database - one eeeeeebepoz export, called 'bepoz' and one that mines the uploaded wine list pdf, called 'winepdf'. I want to use Airflow to manage these pipelines. To do this I need to construct the airflow project and add the pipelines. Also the pipelines will need to be refactored to fit the Airflow DAG. There should be 2 DAGs, one for each pipeline, with a relationship defined between them, see [Cross-Dag Dependencies](https://airflow.apache.org/docs/apache-airflow-providers-standard/stable/sensors/external_task_sensor.html). I'm fine with cannibalising the pre-defined pipeline notebooks, or copy-pasting the code. The end result should be to the local postgres db. From there a 3rd DAG will upload the result to the webapp db for integration by admin. Specifically, the two tables will be merged, preserving the fields from each, then loaded into a webapp side table, with a load process id. A second table will list the time of loading and load process id, loader comment, and a flag to say whether the data has been loaded or not. This will provide a trail from loaded to integrated data. To achieve all of this several tasks need to be achieved:

- add a REST API to the webapp
- simplify the bepoz etl pipeline (more on that later)
- complete the winepdf pipeline
- setup the local airflow project
- add the tasks
- test the dag
- test the rest api
- setup the webapp side loading tables
- define the integration stage (more on that as well)

That's a bit of work.

Regarding the simplification of the bepoz etl pipeline: Currently its organised in a poorly-contrived star schema. The pain point has been that the decomposition of a string into its component fields requires a column to be repeatedly modified throughout a number of stages. What it should be is 1 long CTE chain repeatedly accessing and modifying a comment field. But that's not easy to work on in a notebook environment, so the construction of several tables is used instead. We could use temp tables, but then we're copying all the data across each table. But that's something to worry about down track. So chained temp table access where the comment field is repeatedly degraded.

The integration stage will be developed at a later date, focus on getting the data UP first.

## Milestone: Airflow Orchestrator is Initialised

date: 2025-07-09T11:56

A brief update. Airflow orchestrator has been setup under `orc_airflow` and `wine_list_etl` etl successfully executed. Had some real pain points updating the dags on modification and killing hanging webserver processes, but judicious use of `lsof -i`, `pkill -9` and `airfow dags reserialise` helped solve these problems. A key lesson was how to configure `uv` managed packages to be, well, packages. It is necessary in the projects pyproject.toml to have the following line:

```toml
[tool.uv]
package = true
```

See [project packaging](https://docs.astral.sh/uv/concepts/projects/config/#project-packaging) and . It appears that there is a `uv init --package` option.

To make editable installs work, you need the following:

```toml
[build-system]
requires = ["setuptools"]
build-backend = "setuptools.build_meta"
```

in the project that is going to be installed in editable mode. These two notes are just scratching the surface of the complexities of build systems in Python..

Next step is to integrate `bepoz_wine_etl` into the airflow orchestrator, add a `wine_list_etl` primary key (i.e. create a real database from what is still a staging table), setup the orchestrator to use a definitions project as part of the monorepo for configuration options, then test the merge.

## Wine List Data Integration - A Plan

2025-07-17 14:16

To integrate the data into the wine_wiki webapp we need to use migrations and data migrations. The category and subcategory tables need to be established first, then the wine table, followed by population in the same order. The data needs to be prepared on the wine_list_etl end by creating the category, subcategory and wine tables and exporting them as csv for import into the wine_wiki database during the data migration.

TODO:

- [x] prepare category and subcategory tables.
- [x] add category and subcategory tables to etl.
- [x] prepare wine table
- [x] export all
- [x] prepare migration script
- [x] prepare data migration script
- [x] test
- [x] run on prod

Also, for reference, the pythonanywhere implementation is prod, the local wine_wiki_site project is dev, there is no test server currently.

## Wine List Data Integration - Migration Scripts

2025-07-21 10:32

The migration script will setup the section, subsection and wine_list tables, followed by a data migration to populate them. What do we need? Start with staging tables that import the data from the csv files then load into a set of related tables. Is that how we do it? Not really. The migration file should only set up the final form of the tables.

So we can 1. create the tables, 2. populate the tables with a `RunSQL` command. According to [this blog](https://simpleisbetterthancomplex.com/tutorial/2017/09/26/how-to-create-django-data-migrations.html) the workflow is to generate a migration file with primary keys/foreign keys as nullable, run that file, then create a data migration file, run that one, then a 3rd file with nullable = False, running that one to establish the relationships.

See how we go.

## Wine List Data Integration - Reassigning Fields

2025-07-22 01:26

Inserting the wine_list_etl data fields into the wine_wiki django database naturally led to some redefinitions of fields - namely the categories to sections, and the disintegration of the wine name field. We now have a number of fields we need to piece together to form the lines. The next task is to assemble 'cuvee_name', 'merged_text_ext', and more to mimic the wine list lines. This may require pushing regex extractions back to the etl pipeline, but im not keen for that atm, that can be a downstream task. The key problem is that merged_text_ext for the most part contains a mish-mash of producer, dryness, cuvee name, volume, region, variety, etc. A ton of fields are null now as well, for example: region, subregion, country, and producer. For the most part section/subsection/subsubsection will populate those fields, but also not..

The most important thing right now is to setup a tabular admin editing interface for the modification of these fields.

## Wine List Data Integration - Giving up on Handson Table

2025-07-22 11:05

Managed to get SOMETHING to load but the docs are very sparse, and frankly it looks like if you want to do anything _fancy_ you should do it in javascript instead, the general consensus is that you use Django for backend, implement a REST API then React for the frontend. Which I'm ok with, but not right now. Now I want to push out a functional product. So. The best method of organising the data as it stands is to identify which fields need to be populated in the wine list and get to modification via a spreadsheet program. To do this we need to identify what fields go where and what content needs to be in them.

The wine list is laid out as follows:

vintage, Producer, Cuvee (optional) Region, State/Country, Volume (Optional) Price.

## Wine List Data Integration - Developing a Spreadsheet Tool

2025-07-22 14:03

I have worked through about 1/3 of the wines (champagne and german/austrian riesling being the most complicated) and have realised that to do this properly we need to add some indicator columns, namely a column to show what text has been extracted and an indicator whether the wine is determined to be adequately extracted. The first can be done by substituting the string that is to be extracted with the extracted text, then testing whether the string is empty or not. To do this we need to also have a column for correcting the input text to be extracted as the pdf extraction pipeline mangled a fair quantity of the text. Finally, we need to extract the strings exactly as they appear, for example 'fr' must be extracted as 'fr', not 'france', and we can add more meaning to it later.

The alternative is a lot of case statements..

## Wine List Data Integration - Progress Report

2025-07-25 14:13

So I've managed to extract all the data out of the wine list text into a big wine_list table. Now to get it into the website, again.

## Wine List Data Integration - Initial Steps Completed

2025-07-25 15:52

Ok, its done. A pipeline exists to get all the information from the wine list and it is displaying correctly. Now there is a ton of things to fix:

- [x] reconcile settings between the prod and dev server
- [x] Fix "None" fields in list and wine page
- [x] correct display order of sections

## Wine List Development - Reconciling Settings between Prod and Dev Server

2025-07-25 17:09

[Stackoverflow](https://stackoverflow.com/questions/10664244/django-how-to-manage-development-and-production-settings) recommends using the DJANGO_SETTINGS_MODULE env var. So we can store both settings in the repo and set it in the env var. It simply uses the python module import syntax. As you can import into the settings file at runtime, common settings can live in a `common_settings` module which is imported into `prod_settings`, `dev_settings` etc. and its values overridden within the respective settings module. In [pythonanywhere](https://help.pythonanywhere.com/pages/EnvironmentVariables) the advice is to use python dotenv then call `load_dotenv` in the pythonanywhere WSGI file.

So we're going to want to save the local settings file as the common_settings file, the file on the server as `prod_settings`, create an empty `dev_settings`, import into dev_settings and prod_settings, create the file.. ugh.

## Wine List Development - Progress Report

2025-07-26 01:40

Looking good. Sorted out the settings, fixed the None fields and ordering. Just need to keep moving through the list. Subsubsection headers will be annoying but shouldnt be too difficult.

## Wine List Development - Adding SubSubSection

2025-07-27 10:22

Subsubsection header adds a 3rd level of nesting to the grouped dict in WineListView.

We dont actually need to seperate subsubsection table, but we should for consistency. Doesnt actually need seperation, just redefinition as the column as foreign key and creation of the table.

TODO:

## Wine List Development - Reevaluation of Strategy

2025-07-31 00:10:25

So. I didn't expect the guys to start using the app so quickly, and now I need to manage their data additions while developing what is really an alpha++ system. While trying to add subsubsections I had modified the initial migration to include subsubsection as a foreign key and restructured the migrations to act as though it always was, which is fine as long as I was willing to completely rebuild the database along the way, but now I'm not because I have no idea what the guys have added or not. Ha. And if I wipe their data they'll quickly lose interest. So its really important to add data integrity over feature addition. They don't seem phased by the subsubsection problem, so data integrity is most important. The best way to start working on this is to go back to the prod branch level in dev and start working on that problem, and avoid any further modifications of the migration legacy. Problem with that is that some good changes have been added but not possibly pulled into prod yet. Will have to look into that. Also we should discard any changes to the migrations and then start looking at data integrity first. To do this:

TODO:

- [x] look at where prod is at relative to dev
- [x] swap dev to prod
- [x] branch dev as dev
- [x] fix wine update success url

To look where prod is relative to dev, I'll need to log into the prod server and check the current commit hash, and look at what I've added since. What is that? 877fd804bb79ca0f3505dfc44cc2be3bcdd31776 - Saturday 01:42. (doesnt look like pythonanywhere is using my local time. Fix that?)

So 3 commits, and only the last 1 changes the migrations (I think, need to confirm). Need to now double check the commits to ensure they dont touch migration, push those to prod while performing the opposite with the latest commit and any current uncommited changes - adding changes that dont affect migration. Can I ammend the commit messages to be more clear?

The simplest method should be to create a dev branch then reset main to be the same as prod. Then start bisecting the dev branch, moving migration related changes to a mod-migration branch, testing other changes and pushing them to prod to continue to deliver QoL updates.

Summary:

- [x] create dev branch
- [x] reset prod (main) to same as prod env.
- [x] bisect dev branch to seperate non-migation changes from migration changes
- [ ] test non-migration branch and push successful changes to prod
- [ ] leave other changes on migration branch.

What are the changes to be bisected? What is the strategy?

## Wine List Development - Lost Some Logs

2025-08-02 15:04

Lost some logs when checking out main from dev. didnt know that could happen. Anyway, setup of the dev/main branches is complete and the migration commits separated out. Now need to move the commits into main from dev and test. The question is what is the best way to do that, rebase or merge?

Rebase is used to make main look like its built on top of dev, rewriting the history. dont want that. merge or cherry-pick. Cherry-pick for subsets, merge for everything. We can test it by branching main, cherrypicking then rebasing.

## Wine List Development - Dev Prod Flow Successful

2025-08-02 17:33

Have successfully moved to a dev prod branch flow, as described previously. Work and test on dev, merge into main then push and pull. This flow enables and enforces incremental modifications followed by testing to ensure that changes work as intended and causes of error can be tracked.

Now to fix the success url and add markdown support.

## Wine List Development - Progress

2025-08-04 09:42

Success url fixed and markdown support in description has been added. Now to work through the backlog of TODO's. I have gathered the TODO's here and will sort them..

### Urgent

- [ ] add backup solution
- [ ] add date modified recording to wine update
- [ ] add modifier initials field
- [ ] add user accounts
- [ ] add automatic connection of user to update
- [ ] improve wine update UX by grouping fields
- [ ] add formal revision recording
- [ ] lazy loading of wine list, or pagination.

### Semi Urgent

- [ ] create a subsubsection table with an ordering.
- [ ] redefine subsubsection as a foreign key to the table with the ordering.
- [ ] add ordering by subsubsection in WineListView
- [ ] add `wine.subsubsection` level nesting.
- [ ] add a 3rd level of nesting to the conversion from dict to grouped_dict on line 58.

### Not Urgent

- [ ] figure out method of updating from current uploaded list file.
- [ ] figure out method of backing up data
- [ ] add producer page
- [ ] add geographical unit page
- [ ] add classification page
- [ ] add user accounts
- [ ] add login requirement for all pages
- [ ] add "active" or "inactive" field for wines.
- [ ] add copy of current wine list to website.

## Wine List Development - Backup

2025-08-04 10:21

There are a number of methods of approaching the problem of backing up the database, but as usual, edge cases make developing an in-house solution impractical. [django-dbbackup](https://django-dbbackup.readthedocs.io/en/stable/) is a very popular and current solution. Will test now.

## Wine List Development - Problem with Dev and Main

2025-08-04 12:52

Any changes ive made to main are obviously not reflected in dev, although i was expecting them to. Time to rebase dev on main and start again.

## Placement of Log

2025-08-04 12:53

Having the active log file within the repo is fine until you want to swap branches, suddenly you need to commit the log every time you swap. An argument could be made for that being fine, as long as you never leave a branch until an action is complete, but thats not how this file works, its a time-ordered linear tracking of your activities. So the log needs to leave the repo.

It also doesnt help that wine_wiki_site is a nested git repo within the greater wine_wiki monorepo.

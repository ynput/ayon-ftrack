import ayon_api

from ftrack_common import (
    create_chunks,
    ServerAction,
    get_service_ftrack_icon_url,
    CUST_ATTR_KEY_SERVER_ID,
)


class SyncLinksFromFtrackAction(ServerAction):
    """Prepare project attributes in Anatomy."""

    identifier = "sync.links.from.ftrack.to.ayon"
    label = "AYON Admin"
    variant = "- Sync links to AYON"
    description = "Synchronize links based on ftrack"
    icon = get_service_ftrack_icon_url("AYONAdmin.svg")

    role_list = ["Administrator", "Project Manager"]

    # settings_key = "sync_from_ftrack"

    def discover(self, session, entities, event):
        """Show only on project."""
        if (
            len(entities) != 1
            or entities[0].entity_type.lower() != "project"
        ):
            return False
        return True
        return self.valid_roles(session, entities, event)

    def interface(self, session, entities, event):
        if event["data"].get("values"):
            return None

        project = self.get_project_from_entity(entities[0])
        project_name = project["full_name"]

        ayon_project = ayon_api.get_project(project_name)
        if not ayon_project:
            return {
                "message": f"Project '{project_name}' not found in AYON.",
                "success": False,
            }

        folder_to_folder = []
        task_to_folder = []
        folder_to_task = []
        task_to_task = []

        for link_type in ayon_project["linkTypes"]:
            link_type_name = link_type["linkType"]
            input_type = link_type["inputType"]
            output_type = link_type["outputType"]
            item = {"value": link_type_name, "label": link_type_name}
            if input_type == "folder" and output_type == "folder":
                folder_to_folder.append(item)
            elif input_type == "folder" and output_type == "task":
                folder_to_task.append(item)
            elif input_type == "task" and output_type == "folder":
                task_to_folder.append(item)
            elif input_type == "task" and output_type == "task":
                task_to_task.append(item)

        for items in (
            folder_to_folder,
            task_to_folder,
            folder_to_task,
            task_to_task,
        ):
            items.append({"value": "__skip__", "label": "< Skip >"})

        items = [
            {
                "type": "label",
                "value": "## Link types ##",
            },
            {
                "label": "Folder to folder",
                "type": "enumerator",
                "name": "folder_to_folder",
                "data": folder_to_folder,
                "value": folder_to_folder[0]["value"],
            },
            {
                "label": "Folder to task",
                "type": "enumerator",
                "name": "folder_to_task",
                "data": folder_to_task,
                "value": folder_to_task[0]["value"],
            },
            {
                "label": "Task to folder",
                "type": "enumerator",
                "name": "task_to_folder",
                "data": task_to_folder,
                "value": task_to_folder[0]["value"],
            },
            {
                "label": "Task to task",
                "type": "enumerator",
                "name": "task_to_task",
                "data": task_to_task,
                "value": task_to_task[0]["value"],
            },
        ]

        return {
            "type": "form",
            "items": items,
            "title": "Select AYON link type to synchronize as",
            "submit_button_label": "Confirm",
        }

    def launch(self, session, entities, event):
        self.log.info("Synchronization begins")

        project = self.get_project_from_entity(entities[0])
        project_name = project["full_name"]

        ayon_project = ayon_api.get_project(project_name)
        if not ayon_project:
            return {
                "message": f"Project '{project_name}' not found in AYON.",
                "success": False,
            }

        values = event["data"]["values"]
        folder_to_folder = values["folder_to_folder"]
        folder_to_task = values["folder_to_task"]
        task_to_folder = values["task_to_folder"]
        task_to_task = values["task_to_task"]
        if folder_to_folder == "__skip__":
            folder_to_folder = None
        if folder_to_task == "__skip__":
            folder_to_task = None
        if task_to_folder == "__skip__":
            task_to_folder = None
        if task_to_task == "__skip__":
            task_to_task = None

        if not any((
            folder_to_folder,
            folder_to_task,
            task_to_folder,
            task_to_task
        )):
            return {
                "message": "No link type to sync selected",
                "success": False,
            }

        ayon_id_attr_conf = session.query(
            "select id, key from CustomAttributeConfiguration"
            f" where key is '{CUST_ATTR_KEY_SERVER_ID}'"
        ).first()
        if not ayon_id_attr_conf:
            return {
                "message": "Didn't find AYON id attribute",
                "success": False,
            }

        object_id_by_name = {
            object_type["name"].lower(): object_type["id"]
            for object_type in session.query(
                "select id, name from ObjectType"
            ).all()
        }
        task_type_id = object_id_by_name["task"]

        project_id = project["id"]
        entities = list(session.query(
            "select id, object_type_id from TypedContext"
            f" where project_id is '{project_id}'"
        ).all())
        entities_by_id = {
            entity["id"]: entity
            for entity in entities
        }
        ftrack_task_ids = {
            entity["id"]
            for entity in entities
            if entity["object_type_id"] == task_type_id
        }
        link_mapping = {}
        for chunk in create_chunks(entities_by_id.keys()):
            joined_ids = self.join_filter_values(chunk)
            for link in session.query(
                "select from_id, to_id from TypedContextLink"
                f" where from_id in ({joined_ids})"
            ):
                link_mapping[link["from_id"]] = link["to_id"]

        all_important_ids = (
            set(link_mapping.keys()) | set(link_mapping.values())
        )

        ayon_id_attr_conf_id = ayon_id_attr_conf["id"]
        value_items = []
        for chunk in create_chunks(all_important_ids):
            joined_ids = self.join_filter_values(chunk)
            value_items.extend(session.query(
                "select entity_id, value from CustomAttributeValue"
                f" where configuration_id is '{ayon_id_attr_conf_id}'"
                f" and entity_id in ({joined_ids})"
            ))

        ayon_ftrack_mapping = {}
        ftrack_ayon_mapping = {}
        for value_iem in value_items:
            entity_id = value_iem["entity_id"]
            ayon_id = value_iem["value"]
            if not ayon_id:
                continue
            ayon_ftrack_mapping[ayon_id] = entity_id
            ftrack_ayon_mapping[entity_id] = ayon_id

        for from_id in all_important_ids:
            from_ayon_id = ftrack_ayon_mapping.get(from_id)
            to_id = link_mapping.get(from_id)
            if not from_ayon_id or not to_id:
                continue

            to_ayon_id = ftrack_ayon_mapping.get(to_id)
            from_is_task = from_id in ftrack_task_ids
            to_is_task = to_id in ftrack_task_ids
            if from_is_task and to_is_task:
                link_type_name = task_to_task
            elif from_is_task:
                link_type_name = task_to_folder
            elif to_is_task:
                link_type_name = folder_to_task
            else:
                link_type_name = folder_to_folder

            if link_type_name:
                ayon_api.create_link(
                    project_name,
                    link_type_name,
                    from_ayon_id,
                    "task" if from_is_task else "folder",
                    to_ayon_id,
                    "task" if to_is_task else "folder",
                )

        self.log.info("Synchronization finished")
        return True
